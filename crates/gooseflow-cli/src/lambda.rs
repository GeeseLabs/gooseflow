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

//! Zero-dependency AWS Lambda Custom Runtime (`provided.al2023`) HTTP/1.1 client loop.

use std::collections::BTreeMap;
use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpStream;
use std::net::ToSocketAddrs;
use std::time::Duration;
use std::time::Instant;

use gooseflow_flock::FlockError;
use gooseflow_flock::Result;
use gooseflow_flock::current_utc_ms;
use gooseflow_flock::error::OptionExt;
use gooseflow_flock::error::ResultExt;
use gooseflow_flock::error::ensure;
use serde_json::Value;
use serde_json::json;

use crate::format_error_chain;
use crate::optimize_cmd::OptimizeRunRequest;
use crate::optimize_cmd::execute_optimize_run;

const MAX_LAMBDA_PAYLOAD_BYTES: usize = 16 << 20;
const MAX_LAMBDA_HEADER_BYTES: usize = 64 << 10;
const INITIAL_BODY_CAP: usize = 64 << 10;
const RUNTIME_API_PREFIX: &str = "/2018-06-01/runtime";
const LAMBDA_CLEANUP_RESERVE_MS: i64 = 2_000;

/// Per-invocation metadata extracted from AWS Lambda Runtime API response headers.
#[derive(Clone, Debug)]
pub struct LambdaInvocationContext {
    pub request_id: String,
    pub deadline: Option<Instant>,
}

fn parse_lambda_deadline(raw: &str, now_ms: i64) -> Result<Instant> {
    let trimmed = raw.trim();
    ensure!(
        !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()),
        FlockError::new(format!("invalid Lambda-Runtime-Deadline-Ms `{raw}`"))
    );
    let deadline_ms = trimmed
        .parse::<i64>()
        .or_raise(|| FlockError::new(format!("Lambda-Runtime-Deadline-Ms overflow `{raw}`")))?;
    let usable_ms = deadline_ms
        .saturating_sub(now_ms)
        .saturating_sub(LAMBDA_CLEANUP_RESERVE_MS);
    ensure!(
        usable_ms > 0,
        FlockError::new(format!(
            "Lambda invocation deadline {deadline_ms} ms leaves no usable time after {LAMBDA_CLEANUP_RESERVE_MS} ms cleanup reserve"
        ))
    );
    Instant::now()
        .checked_add(Duration::from_millis(usable_ms as u64))
        .ok_or_raise(|| {
            FlockError::new(format!(
                "Lambda-Runtime-Deadline-Ms `{raw}` overflows monotonic clock"
            ))
        })
}

struct HttpResponse {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn validate_runtime_api_host(host: &str) -> Result<&str> {
    let trimmed = host.trim();
    ensure!(
        !trimmed.is_empty()
            && trimmed.is_ascii()
            && !trimmed.bytes().any(|b| b <= 0x20 || b == 0x7f),
        FlockError::new(format!("invalid AWS_LAMBDA_RUNTIME_API `{host}`"))
    );
    if let Ok(addr) = trimmed.parse::<SocketAddr>() {
        ensure!(
            addr.port() > 0,
            FlockError::new(format!(
                "invalid zero port in AWS_LAMBDA_RUNTIME_API `{host}`"
            ))
        );
        return Ok(trimmed);
    }
    let (name, port_s) = trimmed.rsplit_once(':').ok_or_raise(|| {
        FlockError::new(format!("missing port in AWS_LAMBDA_RUNTIME_API `{host}`"))
    })?;
    let port_ok = !port_s.is_empty()
        && port_s.bytes().all(|b| b.is_ascii_digit())
        && port_s.parse::<u16>().is_ok_and(|p| p > 0);
    let name_ok = !name.is_empty()
        && !name.starts_with('.')
        && !name.ends_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'));
    ensure!(
        port_ok && name_ok,
        FlockError::new(format!(
            "invalid host:port in AWS_LAMBDA_RUNTIME_API `{host}`"
        ))
    );
    Ok(trimmed)
}

fn validate_request_id(req_id: &str) -> Result<&str> {
    let trimmed = req_id.trim();
    ensure!(
        !trimmed.is_empty()
            && trimmed.len() <= 256
            && trimmed != "."
            && !trimmed.contains("..")
            && trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')),
        FlockError::new(format!("invalid Lambda-Runtime-Aws-Request-Id `{req_id}`"))
    );
    Ok(trimmed)
}

fn read_bounded_line(reader: &mut BufReader<TcpStream>, max_bytes: usize) -> Result<String> {
    let mut line = String::new();
    let n = reader
        .take((max_bytes + 1) as u64)
        .read_line(&mut line)
        .or_raise(|| FlockError::new("reading HTTP line from Lambda Runtime API"))?;
    ensure!(
        n > 0,
        FlockError::new("unexpected EOF from Lambda Runtime API")
    );
    ensure!(
        n <= max_bytes && line.ends_with('\n'),
        FlockError::new("HTTP line from Lambda Runtime API exceeded size limit or truncated")
    );
    Ok(line)
}

fn read_chunked_body(reader: &mut BufReader<TcpStream>) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let size_line = read_bounded_line(reader, 4096)?;
        ensure!(
            size_line.ends_with("\r\n"),
            FlockError::new("chunk size line missing CRLF")
        );
        let hex = size_line
            .trim_end_matches("\r\n")
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        ensure!(
            !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()),
            FlockError::new(format!("invalid HTTP chunk size `{hex}`"))
        );
        let chunk_len = usize::from_str_radix(hex, 16)
            .or_raise(|| FlockError::new(format!("HTTP chunk size overflow `{hex}`")))?;
        if chunk_len == 0 {
            let mut trailer_bytes = 0usize;
            loop {
                let trailer = read_bounded_line(reader, MAX_LAMBDA_HEADER_BYTES)?;
                trailer_bytes = trailer_bytes.saturating_add(trailer.len());
                ensure!(
                    trailer_bytes <= MAX_LAMBDA_HEADER_BYTES,
                    FlockError::new("chunked Lambda trailer exceeded 64 KiB cap")
                );
                if trailer == "\r\n" {
                    break;
                }
            }
            break;
        }
        ensure!(
            out.len().saturating_add(chunk_len) <= MAX_LAMBDA_PAYLOAD_BYTES,
            FlockError::new("Lambda Runtime API response exceeded 16 MiB cap")
        );
        let start = out.len();
        out.resize(start + chunk_len, 0);
        reader
            .read_exact(&mut out[start..])
            .or_raise(|| FlockError::new("reading chunked Lambda payload"))?;
        let mut crlf = [0u8; 2];
        reader
            .read_exact(&mut crlf)
            .or_raise(|| FlockError::new("reading chunk terminator"))?;
        ensure!(
            &crlf == b"\r\n",
            FlockError::new("malformed HTTP chunk terminator")
        );
    }
    Ok(out)
}

fn http_request(
    runtime_api: &str,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: Option<&[u8]>,
    read_timeout: Option<Duration>,
) -> Result<HttpResponse> {
    let host = validate_runtime_api_host(runtime_api)?;
    let addrs: Vec<_> = host
        .to_socket_addrs()
        .or_raise(|| FlockError::new(format!("resolving AWS_LAMBDA_RUNTIME_API `{host}`")))?
        .collect();
    ensure!(
        !addrs.is_empty(),
        FlockError::new(format!(
            "AWS_LAMBDA_RUNTIME_API `{host}` resolved to no socket addresses"
        ))
    );
    let connect_cap = read_timeout
        .unwrap_or(Duration::from_secs(30))
        .min(Duration::from_secs(30));
    let mut last_err = None;
    let mut connected = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, connect_cap) {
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
            "connecting to AWS_LAMBDA_RUNTIME_API `{host}`{detail}"
        ))
    })?;
    stream
        .set_write_timeout(Some(Duration::from_secs(30)))
        .or_raise(|| FlockError::new("setting Lambda write timeout"))?;
    stream
        .set_read_timeout(read_timeout)
        .or_raise(|| FlockError::new("setting Lambda read timeout"))?;

    let payload = body.unwrap_or(&[]);
    let mut req_buf = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n");
    if body.is_some() {
        req_buf.push_str("Content-Type: application/json\r\n");
        req_buf.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    for (k, v) in extra_headers {
        req_buf.push_str(&format!("{k}: {v}\r\n"));
    }
    req_buf.push_str("\r\n");
    stream
        .write_all(req_buf.as_bytes())
        .or_raise(|| FlockError::new("writing Lambda Runtime API headers"))?;
    if !payload.is_empty() {
        stream
            .write_all(payload)
            .or_raise(|| FlockError::new("writing Lambda Runtime API body"))?;
    }
    stream
        .flush()
        .or_raise(|| FlockError::new("flushing Lambda Runtime API request"))?;

    let mut reader = BufReader::new(stream);
    let status_line = read_bounded_line(&mut reader, MAX_LAMBDA_HEADER_BYTES)?;
    let mut header_bytes = status_line.len();
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or("");
    ensure!(
        matches!(version, "HTTP/1.0" | "HTTP/1.1"),
        FlockError::new(format!("invalid HTTP version in `{status_line}`"))
    );
    let status = parts
        .next()
        .and_then(|s| s.parse::<u16>().ok())
        .filter(|&c| (100..=599).contains(&c))
        .ok_or_raise(|| FlockError::new(format!("invalid HTTP status line `{status_line}`")))?;

    let mut headers = BTreeMap::<String, String>::new();
    let mut content_length: Option<usize> = None;
    let mut transfer_codings: Vec<String> = Vec::new();
    loop {
        let line = read_bounded_line(&mut reader, MAX_LAMBDA_HEADER_BYTES)?;
        header_bytes = header_bytes.saturating_add(line.len());
        ensure!(
            header_bytes <= MAX_LAMBDA_HEADER_BYTES,
            FlockError::new("Lambda Runtime API headers exceeded 64 KiB cap")
        );
        if line == "\r\n" || line == "\n" {
            break;
        }
        let (k, v) = line
            .split_once(':')
            .ok_or_raise(|| FlockError::new(format!("malformed HTTP header `{line}`")))?;
        let name = k.trim().to_ascii_lowercase();
        let val = v.trim();
        if name == "content-length" {
            ensure!(
                !val.is_empty() && val.bytes().all(|b| b.is_ascii_digit()),
                FlockError::new(format!("invalid Content-Length `{val}`"))
            );
            let parsed = val
                .parse::<usize>()
                .or_raise(|| FlockError::new(format!("Content-Length overflow `{val}`")))?;
            ensure!(
                content_length.is_none_or(|prev| prev == parsed),
                FlockError::new("conflicting duplicate Content-Length headers")
            );
            content_length = Some(parsed);
        } else if name == "transfer-encoding" {
            for coding in val.split(',').map(|c| c.trim().to_ascii_lowercase()) {
                if !coding.is_empty() {
                    transfer_codings.push(coding);
                }
            }
        }
        headers.insert(name, val.to_owned());
    }

    let resp_body = if matches!(status, 204 | 304) {
        Vec::new()
    } else if !transfer_codings.is_empty() {
        ensure!(
            transfer_codings.as_slice() == ["chunked"],
            FlockError::new(format!(
                "unsupported Transfer-Encoding: {:?}",
                transfer_codings
            ))
        );
        read_chunked_body(&mut reader)?
    } else if let Some(len) = content_length {
        ensure!(
            len <= MAX_LAMBDA_PAYLOAD_BYTES,
            FlockError::new("Lambda Runtime API response exceeded 16 MiB cap")
        );
        let mut buf = Vec::with_capacity(len.min(INITIAL_BODY_CAP));
        reader
            .take(len as u64)
            .read_to_end(&mut buf)
            .or_raise(|| FlockError::new("reading Lambda Runtime API body"))?;
        ensure!(
            buf.len() == len,
            FlockError::new(format!(
                "truncated Lambda Runtime API body: expected {len} bytes, got {}",
                buf.len()
            ))
        );
        buf
    } else {
        let mut buf = Vec::new();
        reader
            .take((MAX_LAMBDA_PAYLOAD_BYTES + 1) as u64)
            .read_to_end(&mut buf)
            .or_raise(|| FlockError::new("reading Lambda Runtime API body"))?;
        ensure!(
            buf.len() <= MAX_LAMBDA_PAYLOAD_BYTES,
            FlockError::new("Lambda Runtime API response exceeded 16 MiB cap")
        );
        buf
    };
    Ok(HttpResponse {
        status,
        headers,
        body: resp_body,
    })
}

fn post_lambda_error(
    runtime_api: &str,
    endpoint: &str,
    err: &gooseflow_flock::Exn<FlockError>,
) -> Result<()> {
    let payload = serde_json::to_vec(&json!({
        "errorMessage": format_error_chain(err),
        "errorType": "GooseFlow.OptimizeError",
    }))
    .or_raise(|| FlockError::new("serializing Lambda error payload"))?;
    let resp = http_request(
        runtime_api,
        "POST",
        endpoint,
        &[(
            "Lambda-Runtime-Function-Error-Type",
            "GooseFlow.OptimizeError",
        )],
        Some(&payload),
        Some(Duration::from_secs(30)),
    )?;
    ensure!(
        (200..300).contains(&resp.status),
        FlockError::new(format!("Lambda error POST returned HTTP {}", resp.status))
    );
    Ok(())
}

/// Runs the AWS Lambda Custom Runtime (`provided.al2023`) invocation loop against `runtime_api`.
pub fn run_lambda_loop(
    runtime_api: &str,
    max_invocations: Option<usize>,
    handler: impl Fn(&[u8]) -> Result<Value>,
) -> Result<()> {
    run_lambda_loop_with_context(runtime_api, max_invocations, |_ctx, body| handler(body))
}

/// Runs the AWS Lambda Custom Runtime invocation loop, passing parsed
/// [`LambdaInvocationContext`] (request ID and deadline with 2s cleanup reserve) to `handler`.
pub fn run_lambda_loop_with_context(
    runtime_api: &str,
    max_invocations: Option<usize>,
    handler: impl Fn(&LambdaInvocationContext, &[u8]) -> Result<Value>,
) -> Result<()> {
    let mut handled = 0usize;
    while max_invocations.is_none_or(|cap| handled < cap) {
        // Once `/invocation/next` is entered, AWS Lambda treats runtime init as complete and
        // rejects `/runtime/init/error` with HTTP 403, so errors here return directly.
        let next = http_request(
            runtime_api,
            "GET",
            &format!("{RUNTIME_API_PREFIX}/invocation/next"),
            &[],
            None,
            None,
        )?;
        ensure!(
            next.status == 200,
            FlockError::new(format!(
                "Lambda invocation/next returned HTTP {}",
                next.status
            ))
        );
        let req_id_raw = next
            .headers
            .get("lambda-runtime-aws-request-id")
            .ok_or_raise(|| FlockError::new("missing Lambda-Runtime-Aws-Request-Id header"))?;
        let req_id = validate_request_id(req_id_raw)?.to_owned();
        let error_path = format!("{RUNTIME_API_PREFIX}/invocation/{req_id}/error");

        let deadline_res = next
            .headers
            .get("lambda-runtime-deadline-ms")
            .map(|raw| parse_lambda_deadline(raw, current_utc_ms()))
            .transpose();
        let outcome = match deadline_res {
            Ok(deadline) => {
                let ctx = LambdaInvocationContext {
                    request_id: req_id.clone(),
                    deadline,
                };
                handler(&ctx, &next.body)
            }
            Err(err) => Err(err),
        };

        match outcome {
            Ok(output) => {
                let bytes = serde_json::to_vec(&output)
                    .or_raise(|| FlockError::new("serializing Lambda invocation response"))?;
                let post_res = http_request(
                    runtime_api,
                    "POST",
                    &format!("{RUNTIME_API_PREFIX}/invocation/{req_id}/response"),
                    &[],
                    Some(&bytes),
                    Some(Duration::from_secs(30)),
                )
                .and_then(|resp| {
                    ensure!(
                        (200..300).contains(&resp.status),
                        FlockError::new(format!(
                            "Lambda response POST returned HTTP {}",
                            resp.status
                        ))
                    );
                    Ok(())
                });
                if let Err(err) = post_res {
                    let _ = post_lambda_error(runtime_api, &error_path, &err);
                    return Err(err);
                }
            }
            Err(err) => {
                post_lambda_error(runtime_api, &error_path, &err)?;
            }
        }
        handled += 1;
    }
    Ok(())
}

/// Parses an AWS Lambda event payload into an [`OptimizeRunRequest`] and runs
/// `execute_optimize_run`.
pub fn handle_lambda_event(raw_event: &[u8]) -> Result<Value> {
    handle_lambda_event_with_context(None, raw_event)
}

/// Parses an AWS Lambda event payload with optional [`LambdaInvocationContext`] (request ID +
/// invocation deadline) and runs `execute_optimize_run`.
pub fn handle_lambda_event_with_context(
    ctx: Option<&LambdaInvocationContext>,
    raw_event: &[u8],
) -> Result<Value> {
    let trimmed = std::str::from_utf8(raw_event)
        .or_raise(|| FlockError::new("Lambda event payload is not valid UTF-8"))?
        .trim();
    let mut req: OptimizeRunRequest = if trimmed.is_empty() {
        OptimizeRunRequest::default()
    } else {
        let val: Value = serde_json::from_str(trimmed)
            .or_raise(|| FlockError::new("invalid JSON in Lambda event payload"))?;
        if val.is_null() {
            OptimizeRunRequest::default()
        } else if val.get("source").and_then(Value::as_str) == Some("aws.events") {
            match val.get("detail") {
                Some(Value::Object(map)) if !map.is_empty() => {
                    serde_json::from_value(Value::Object(map.clone())).or_raise(|| {
                        FlockError::new("invalid EventBridge detail payload for Auto-Optimize")
                    })?
                }
                None | Some(Value::Null) | Some(Value::Object(_)) => OptimizeRunRequest::default(),
                Some(_) => {
                    return Err(FlockError::new(
                        "EventBridge `detail` must be a JSON object or null",
                    )
                    .into());
                }
            }
        } else {
            serde_json::from_value(val)
                .or_raise(|| FlockError::new("invalid Auto-Optimize Lambda event fields"))?
        }
    };
    if let Some(c) = ctx {
        req.deadline = c.deadline;
    }
    let report = execute_optimize_run(&req)?;
    serde_json::to_value(report).or_raise(|| FlockError::new("serializing optimize report JSON"))
}

/// Entrypoint for AWS Lambda Custom Runtime (`provided.al2023`).
pub fn run_lambda_runtime(runtime_api: &str, max_invocations: Option<usize>) -> Result<()> {
    validate_runtime_api_host(runtime_api)?;
    run_lambda_loop_with_context(runtime_api, max_invocations, |ctx, raw| {
        handle_lambda_event_with_context(Some(ctx), raw)
    })
}
