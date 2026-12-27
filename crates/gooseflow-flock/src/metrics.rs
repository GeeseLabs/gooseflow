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

//! Lightweight HTTP observability server (`/healthz`, `/readyz`, `/metrics`)
//! for `gooseflow up --watch`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use crate::cascade::CascadeMode;
use crate::cascade::TableCatalogState;
use crate::controller::FlockTickReport;
use crate::error::FlockError;
use crate::error::Result;
use crate::error::ResultExt;

const MAX_REQUEST_HEAD_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, Default)]
struct ModelMetrics {
    refresh_lag_ms: Option<i64>,
    refresh_counts: BTreeMap<&'static str, u64>,
    error_count: u64,
    last_wave_duration_ms: u64,
    wave_duration_ms_sum: u64,
    wave_duration_ms_count: u64,
}

#[derive(Clone, Debug, Default)]
struct MetricsState {
    ticks_total: u64,
    last_tick_duration_ms: u64,
    last_tick_timestamp_ms: i64,
    models: BTreeMap<String, ModelMetrics>,
}

/// Thread-safe Prometheus metrics registry updated by [`crate::FlockController`].
#[derive(Debug, Default)]
pub struct WatchMetrics {
    ready: AtomicBool,
    state: Mutex<MetricsState>,
}

fn mode_label(mode: CascadeMode) -> &'static str {
    match mode {
        CascadeMode::NoOp => "noop",
        CascadeMode::IncrementalDelta => "incremental_delta",
        CascadeMode::IncrementalSnapshotDiff => "incremental_snapshot_diff",
        CascadeMode::AffectedPartitions => "affected_partitions",
        CascadeMode::Full => "full",
    }
}

fn escape_prom_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

impl WatchMetrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Records an error for `model` (for example, an isolated expired-watermark
    /// failure or wave execution error).
    pub fn record_model_error(&self, model: &str) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.models.entry(model.to_owned()).or_default();
        entry.error_count = entry.error_count.saturating_add(1);
    }

    /// Updates tick counters, per-model refresh lag, refresh counts by mode,
    /// error counts, and wave durations after a control tick.
    pub fn record_tick(
        &self,
        now_ms: i64,
        tick_duration_ms: u64,
        catalog: &BTreeMap<String, TableCatalogState>,
        report: &FlockTickReport,
    ) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.ticks_total = guard.ticks_total.saturating_add(1);
        guard.last_tick_duration_ms = tick_duration_ms;
        guard.last_tick_timestamp_ms = now_ms;

        // Track every model referenced by this tick (up-to-date, deferred, or executed).
        for table in &report.plan.up_to_date {
            guard.models.entry(table.clone()).or_default();
        }
        for def in &report.plan.deferred {
            guard.models.entry(def.table.clone()).or_default();
        }
        for wave in &report.executed {
            let entry = guard.models.entry(wave.table.clone()).or_default();
            let mode = mode_label(wave.mode);
            *entry.refresh_counts.entry(mode).or_insert(0) += 1;

            if let Some(run) = catalog.get(&wave.table).and_then(|s| s.last_run.as_ref()) {
                entry.last_wave_duration_ms = run.wall_ms;
                entry.wave_duration_ms_sum = entry.wave_duration_ms_sum.saturating_add(run.wall_ms);
                entry.wave_duration_ms_count = entry.wave_duration_ms_count.saturating_add(1);
            }
            if wave.blocker.is_some() || wave.quality_gate.iter().any(|q| q.blocked()) {
                entry.error_count = entry.error_count.saturating_add(1);
            }
        }

        // Refresh lag gauge across all tracked models.
        for (model, entry) in &mut guard.models {
            if let Some(last_ms) = catalog.get(model).and_then(|s| s.last_refresh_ms) {
                entry.refresh_lag_ms = Some(now_ms.saturating_sub(last_ms).max(0));
            }
        }

        drop(guard);
        self.mark_ready();
    }

    /// Renders all metrics in Prometheus text exposition format (`0.0.4`).
    pub fn render_prometheus(&self) -> String {
        let guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = String::with_capacity(1024);

        let _ = writeln!(
            out,
            "# HELP gooseflow_ticks_total Total number of watch control ticks completed."
        );
        let _ = writeln!(out, "# TYPE gooseflow_ticks_total counter");
        let _ = writeln!(out, "gooseflow_ticks_total {}", guard.ticks_total);

        let _ = writeln!(
            out,
            "# HELP gooseflow_tick_duration_ms Wall-clock duration of the latest watch control tick in milliseconds."
        );
        let _ = writeln!(out, "# TYPE gooseflow_tick_duration_ms gauge");
        let _ = writeln!(
            out,
            "gooseflow_tick_duration_ms {}",
            guard.last_tick_duration_ms
        );

        let _ = writeln!(
            out,
            "# HELP gooseflow_last_tick_timestamp_ms UTC epoch milliseconds of the latest watch control tick."
        );
        let _ = writeln!(out, "# TYPE gooseflow_last_tick_timestamp_ms gauge");
        let _ = writeln!(
            out,
            "gooseflow_last_tick_timestamp_ms {}",
            guard.last_tick_timestamp_ms
        );

        let _ = writeln!(
            out,
            "# HELP gooseflow_model_refresh_lag_ms Current staleness lag per Flow Table model in milliseconds."
        );
        let _ = writeln!(out, "# TYPE gooseflow_model_refresh_lag_ms gauge");
        for (model, m) in &guard.models {
            if let Some(lag) = m.refresh_lag_ms {
                let label = escape_prom_label(model);
                let _ = writeln!(
                    out,
                    "gooseflow_model_refresh_lag_ms{{model=\"{label}\"}} {lag}"
                );
            }
        }

        let _ = writeln!(
            out,
            "# HELP gooseflow_model_refresh_total Total Flow Table refresh executions by model and mode."
        );
        let _ = writeln!(out, "# TYPE gooseflow_model_refresh_total counter");
        for (model, m) in &guard.models {
            let label = escape_prom_label(model);
            for (mode, count) in &m.refresh_counts {
                let _ = writeln!(
                    out,
                    "gooseflow_model_refresh_total{{model=\"{label}\",mode=\"{mode}\"}} {count}"
                );
            }
        }

        let _ = writeln!(
            out,
            "# HELP gooseflow_model_error_total Total refresh, quality-gate, or watermark errors per model."
        );
        let _ = writeln!(out, "# TYPE gooseflow_model_error_total counter");
        for (model, m) in &guard.models {
            let label = escape_prom_label(model);
            let _ = writeln!(
                out,
                "gooseflow_model_error_total{{model=\"{label}\"}} {}",
                m.error_count
            );
        }

        let _ = writeln!(
            out,
            "# HELP gooseflow_model_wave_duration_ms Duration of the latest executed wave per model in milliseconds."
        );
        let _ = writeln!(out, "# TYPE gooseflow_model_wave_duration_ms gauge");
        for (model, m) in &guard.models {
            if m.wave_duration_ms_count > 0 {
                let label = escape_prom_label(model);
                let _ = writeln!(
                    out,
                    "gooseflow_model_wave_duration_ms{{model=\"{label}\"}} {}",
                    m.last_wave_duration_ms
                );
            }
        }

        let _ = writeln!(
            out,
            "# HELP gooseflow_model_wave_duration_ms_sum Cumulative executed wave duration per model in milliseconds."
        );
        let _ = writeln!(out, "# TYPE gooseflow_model_wave_duration_ms_sum counter");
        for (model, m) in &guard.models {
            if m.wave_duration_ms_count > 0 {
                let label = escape_prom_label(model);
                let _ = writeln!(
                    out,
                    "gooseflow_model_wave_duration_ms_sum{{model=\"{label}\"}} {}",
                    m.wave_duration_ms_sum
                );
            }
        }

        let _ = writeln!(
            out,
            "# HELP gooseflow_model_wave_duration_ms_count Cumulative executed wave count per model."
        );
        let _ = writeln!(out, "# TYPE gooseflow_model_wave_duration_ms_count counter");
        for (model, m) in &guard.models {
            if m.wave_duration_ms_count > 0 {
                let label = escape_prom_label(model);
                let _ = writeln!(
                    out,
                    "gooseflow_model_wave_duration_ms_count{{model=\"{label}\"}} {}",
                    m.wave_duration_ms_count
                );
            }
        }

        out
    }
}

/// Minimal background HTTP/1.1 server exposing `/healthz`, `/readyz`, and `/metrics`.
pub struct MetricsServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MetricsServer {
    /// Binds `bind_addr` synchronously and spawns a background listener thread.
    pub fn start(bind_addr: &str, metrics: Arc<WatchMetrics>) -> Result<Self> {
        let trimmed = bind_addr.trim();
        let listener = TcpListener::bind(trimmed).or_raise(|| {
            FlockError::new(format!("binding GooseFlow metrics server on `{trimmed}`"))
        })?;
        let addr = listener
            .local_addr()
            .or_raise(|| FlockError::new("inspecting GooseFlow metrics server local address"))?;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);

        let handle = thread::Builder::new()
            .name("gooseflow-metrics".to_owned())
            .spawn(move || {
                for incoming in listener.incoming() {
                    if stop_flag.load(Ordering::Acquire) {
                        break;
                    }
                    if let Ok(mut stream) = incoming {
                        handle_connection(&mut stream, &metrics);
                    }
                }
            })
            .or_raise(|| FlockError::new("spawning GooseFlow metrics server thread"))?;

        Ok(Self {
            addr,
            stop,
            handle: Some(handle),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shutdown(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.stop.store(true, Ordering::Release);
        // Connect once to immediately unblock `listener.incoming()` without polling or sleep.
        let wake_addr = if self.addr.ip().is_unspecified() {
            if self.addr.is_ipv4() {
                SocketAddr::from(([127, 0, 0, 1], self.addr.port()))
            } else {
                SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], self.addr.port()))
            }
        } else {
            self.addr
        };
        let _ = TcpStream::connect_timeout(&wake_addr, Duration::from_millis(250));
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for MetricsServer {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

fn handle_connection(stream: &mut TcpStream, metrics: &WatchMetrics) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let mut head = Vec::with_capacity(512);
    let mut buf = [0u8; 1024];
    let mut found_end = false;
    while head.len() < MAX_REQUEST_HEAD_BYTES {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                let take = n.min(MAX_REQUEST_HEAD_BYTES - head.len());
                head.extend_from_slice(&buf[..take]);
                if head.windows(4).any(|w| w == b"\r\n\r\n")
                    || head.windows(2).any(|w| w == b"\n\n")
                {
                    found_end = true;
                    break;
                }
            }
            Err(_) => return,
        }
    }
    if !found_end && head.is_empty() {
        return;
    }
    let request_line = std::str::from_utf8(&head)
        .ok()
        .and_then(|s| s.lines().next())
        .unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let path = target.split('?').next().unwrap_or(target);

    if method != "GET" && method != "HEAD" {
        write_response(
            stream,
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            "method not allowed\n",
            false,
        );
        return;
    }
    let head_only = method == "HEAD";
    match path {
        "/healthz" => write_response(
            stream,
            "200 OK",
            "text/plain; charset=utf-8",
            "ok\n",
            head_only,
        ),
        "/readyz" => {
            if metrics.is_ready() {
                write_response(
                    stream,
                    "200 OK",
                    "text/plain; charset=utf-8",
                    "ready\n",
                    head_only,
                );
            } else {
                write_response(
                    stream,
                    "503 Service Unavailable",
                    "text/plain; charset=utf-8",
                    "not ready\n",
                    head_only,
                );
            }
        }
        "/metrics" => {
            let body = metrics.render_prometheus();
            write_response(
                stream,
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                &body,
                head_only,
            );
        }
        _ => write_response(
            stream,
            "404 Not Found",
            "text/plain; charset=utf-8",
            "not found\n",
            head_only,
        ),
    }
}

fn write_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &str,
    head_only: bool,
) {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes());
    if !head_only {
        let _ = stream.write_all(body.as_bytes());
    }
    let _ = stream.flush();
}
