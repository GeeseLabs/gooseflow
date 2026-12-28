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

//! Positive and negative integration tests for GooseFlow Trilogy runtime alignment:
//! - HTTPS TLS (`https://`) client transport, `X-Goose-Tenant`, `max_poll_rounds`, `429`/`503`
//!   backoff
//! - `GOOSE_CONNECT`, `--token`, `--token-file`, and `~/.config/goose/goose.toml` resolution
//! - Single-daemon `models.sql` with upstream macro views AND downstream `CREATE VIEW` over `CREATE
//!   FLOW TABLE`
//! - Per-model expired-watermark isolation in `--watch` mode
//! - Native ScopeQL in `CREATE FLOW TABLE` and `CREATE VIEW`
//! - `iceberg_rest` catalog support via `goose-iceberg-catalog::RestCatalog`
//! - Observability `/healthz`, `/readyz`, and Prometheus `/metrics` server

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use gooseflow_flock::CascadeMode;
use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::FlockClientConfig;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRequest;
use gooseflow_flock::FlockJobState;
use gooseflow_flock::HttpFlockClient;
use gooseflow_flock::InMemoryFlockExecutor;
use gooseflow_flock::MetricsServer;
use gooseflow_flock::QueryKind;
use gooseflow_flock::Result;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::UpstreamTransition;
use gooseflow_flock::ViewPublishOutcome;
use gooseflow_flock::WarehouseStore;
use gooseflow_flock::WatchMetrics;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::build_cascade_plan_with_options;
use gooseflow_flock::load_model_decls_from_path;
use gooseflow_flock::loader::FlockConnectionRequest;
use gooseflow_flock::loader::load_warehouse_store_from_goosefile;
use gooseflow_flock::loader::parse_client_config;
use gooseflow_flock::loader::resolve_client_config_path_with_env;
use gooseflow_flock::loader::resolve_flock_connection_with_env;
use gooseflow_flock::parse_flow_table;
use gooseflow_flock::parse_model_decls;
use gooseflow_flock::parse_view;
use gooseflow_flock::sql_ast::classify_query_ast;
use gooseflow_flock::sql_ast::extract_sources_from_query;
use gooseflow_flock::sql_ast::parse_select_query;
use serde_json::Value;
use serde_json::json;

fn generate_test_tls_certs(dir: &Path) -> (String, String, String) {
    use std::process::Command;

    let ca_key = dir.join("ca.key");
    let ca_cert = dir.join("ca.pem");
    let ca_cnf = dir.join("ca.cnf");
    let srv_key = dir.join("srv.key");
    let srv_csr = dir.join("srv.csr");
    let srv_cert = dir.join("srv.pem");
    let ext = dir.join("ext.cnf");

    std::fs::write(
        &ca_cnf,
        "[req]\ndistinguished_name = dn\nx509_extensions = v3_ca\nprompt = no\n[dn]\nCN = GooseFlow Test CA\n[v3_ca]\nbasicConstraints = critical,CA:TRUE\nkeyUsage = critical,keyCertSign,cRLSign\nsubjectKeyIdentifier = hash\nauthorityKeyIdentifier = keyid:always,issuer\n",
    )
    .unwrap();
    std::fs::write(
        &ext,
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid,issuer\nsubjectAltName=IP:127.0.0.1,DNS:localhost\n",
    )
    .unwrap();

    // 1. Self-signed root CA (RSA-2048, SHA-256, 365 days, RFC 5280 v3 CA extensions; portable
    //    across LibreSSL on macOS and OpenSSL 3.x on Linux).
    let st = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-sha256",
            "-newkey",
            "rsa:2048",
            "-keyout",
            ca_key.to_str().unwrap(),
            "-out",
            ca_cert.to_str().unwrap(),
            "-days",
            "365",
            "-nodes",
            "-config",
            ca_cnf.to_str().unwrap(),
            "-extensions",
            "v3_ca",
        ])
        .status()
        .expect("run openssl for CA cert");
    assert!(st.success(), "openssl CA generation failed");

    // 2. Server key + CSR (RSA-2048, SHA-256).
    let st = Command::new("openssl")
        .args([
            "req",
            "-sha256",
            "-newkey",
            "rsa:2048",
            "-keyout",
            srv_key.to_str().unwrap(),
            "-out",
            srv_csr.to_str().unwrap(),
            "-nodes",
            "-subj",
            "/CN=localhost",
        ])
        .status()
        .expect("run openssl for server CSR");
    assert!(st.success(), "openssl CSR generation failed");

    // 3. Sign server leaf cert with CA (SHA-256, 365 days <= Apple 398-day limit).
    let st = Command::new("openssl")
        .args([
            "x509",
            "-req",
            "-sha256",
            "-in",
            srv_csr.to_str().unwrap(),
            "-CA",
            ca_cert.to_str().unwrap(),
            "-CAkey",
            ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            srv_cert.to_str().unwrap(),
            "-days",
            "365",
            "-extfile",
            ext.to_str().unwrap(),
        ])
        .status()
        .expect("run openssl to sign server cert");
    assert!(st.success(), "openssl leaf cert signing failed");

    (
        std::fs::read_to_string(&ca_cert).unwrap(),
        std::fs::read_to_string(&srv_cert).unwrap(),
        std::fs::read_to_string(&srv_key).unwrap(),
    )
}

fn env_map(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
    let map: BTreeMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    move |key: &str| map.get(key).cloned()
}

fn read_http_from_stream<R: Read>(stream: &mut R) -> String {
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
        let n = match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break,
        };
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
                    content_length = v.trim().parse::<usize>().unwrap_or(0);
                }
            }
        }
    }
    String::from_utf8_lossy(&raw).into_owned()
}

fn send_http(stream: &mut TcpStream, status: &str, headers: &[(&str, &str)], body: &str) {
    let mut resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in headers {
        resp.push_str(&format!("{k}: {v}\r\n"));
    }
    resp.push_str("\r\n");
    resp.push_str(body);
    stream.write_all(resp.as_bytes()).unwrap();
    stream.flush().unwrap();
    let _ = stream.shutdown(Shutdown::Write);
}

#[test]
fn https_tls_roundtrip_and_untrusted_cert_fail_closed() -> Result<()> {
    use rustls::ServerConfig;
    use rustls::ServerConnection;
    use rustls::StreamOwned;
    use rustls_pki_types::CertificateDer;
    use rustls_pki_types::PrivateKeyDer;
    use rustls_pki_types::pem::PemObject;

    let cert_dir = tempfile::tempdir().unwrap();
    let (ca_pem, srv_cert_pem, srv_key_pem) = generate_test_tls_certs(cert_dir.path());
    let cert = CertificateDer::from_pem_slice(srv_cert_pem.as_bytes()).unwrap();
    let key = PrivateKeyDer::from_pem_slice(srv_key_pem.as_bytes()).unwrap();
    let tls_cfg = Arc::new(
        ServerConfig::builder_with_provider(
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        )
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap(),
    );

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let tls_srv_cfg = Arc::clone(&tls_cfg);
    let server = thread::spawn(move || {
        // 1. Untrusted client connection fails during TLS handshake.
        if let Ok((stream, _)) = listener.accept() {
            let conn = ServerConnection::new(Arc::clone(&tls_srv_cfg)).unwrap();
            let mut tls = StreamOwned::new(conn, stream);
            let mut drain = [0u8; 64];
            let _ = tls.read(&mut drain);
        }

        // 2. Trusted client POST /api/v1/jobs -> 202 RUNNING
        let (stream, _) = listener.accept().unwrap();
        let conn = ServerConnection::new(Arc::clone(&tls_srv_cfg)).unwrap();
        let mut tls = StreamOwned::new(conn, stream);
        let req1 = read_http_from_stream(&mut tls);
        assert!(req1.starts_with("POST /api/v1/jobs HTTP/1.1"), "{req1}");
        assert!(req1.contains("Authorization: Bearer tls-secret"), "{req1}");
        assert!(req1.contains("X-Goose-Tenant: gooseflow-p0"), "{req1}");
        let b1 = r#"{"job_id":"tls-7","state":"RUNNING"}"#;
        let r1 = format!(
            "HTTP/1.1 202 Accepted\r\nX-Goose-Coordinator-Id: coord-tls\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{b1}",
            b1.len()
        );
        tls.write_all(r1.as_bytes()).unwrap();
        tls.flush().unwrap();
        drop(tls);

        // 3. Trusted client GET /api/v1/jobs/tls-7 -> 200 SUCCEEDED
        let (stream, _) = listener.accept().unwrap();
        let conn = ServerConnection::new(Arc::clone(&tls_srv_cfg)).unwrap();
        let mut tls = StreamOwned::new(conn, stream);
        let req2 = read_http_from_stream(&mut tls);
        assert!(
            req2.starts_with("GET /api/v1/jobs/tls-7?wait_ms="),
            "{req2}"
        );
        assert!(req2.contains("X-Goose-Coordinator-Id: coord-tls"), "{req2}");
        assert!(req2.contains("X-Goose-Tenant: gooseflow-p0"), "{req2}");
        let b2 = r#"{"job_id":"tls-7","state":"SUCCEEDED","total_rows":9,"wall_ms":3.0}"#;
        let r2 = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{b2}",
            b2.len()
        );
        tls.write_all(r2.as_bytes()).unwrap();
        tls.flush().unwrap();
    });

    let https_url = format!("https://127.0.0.1:{}", addr.port());

    // Negative: untrusted self-signed cert MUST fail closed.
    let untrusted = HttpFlockClient::new(FlockClientConfig::new(&https_url))?;
    assert!(
        untrusted
            .submit(&FlockJobRequest {
                sql: "SELECT 1".into(),
                ..Default::default()
            })
            .is_err(),
        "untrusted HTTPS certificate must be rejected"
    );

    // Negative: invalid schemes / userinfo / empty endpoint rejected.
    for bad in [
        "",
        "ftp://127.0.0.1:8080",
        "https://user:pass@127.0.0.1:8080",
        "https://127.0.0.1:8080?x=1",
    ] {
        assert!(
            HttpFlockClient::new(FlockClientConfig::new(bad)).is_err(),
            "expected invalid endpoint `{bad}` to fail"
        );
    }

    // Positive: trusted custom CA PEM completes TLS submit + poll roundtrip.
    let mut cfg = FlockClientConfig::new(&https_url);
    cfg.bearer_token = Some("tls-secret".into());
    cfg.root_ca_pem = Some(ca_pem);
    let trusted = HttpFlockClient::new(cfg)?;
    assert_eq!(trusted.base_url(), https_url);
    let rec = trusted.submit_and_wait(&FlockJobRequest {
        sql: "SELECT 1".into(),
        tenant_id: Some("gooseflow-p0".into()),
        ..Default::default()
    })?;
    assert_eq!(rec.job_id, "tls-7");
    assert_eq!(rec.state, FlockJobState::Succeeded);
    assert_eq!(rec.total_rows, 9);

    server.join().unwrap();
    Ok(())
}

#[test]
fn http_client_honors_max_poll_rounds_tenant_override_and_429_503_backoff() -> Result<()> {
    // 1. Transient 429 + 503 retry backoff succeeds on attempt 3; explicit client tenant overrides
    //    per-request tenant_id.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_tenants = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_srv = Arc::clone(&seen_tenants);
    let srv = thread::spawn(move || {
        // Attempt 1: 429 with Retry-After: 0
        let (mut s1, _) = listener.accept().unwrap();
        let r1 = read_http_from_stream(&mut s1);
        seen_srv.lock().unwrap().push(r1);
        send_http(
            &mut s1,
            "429 Too Many Requests",
            &[("Retry-After", "0")],
            r#"{"error_code":"RATE_LIMITED","error":"busy"}"#,
        );
        // Attempt 2: 503
        let (mut s2, _) = listener.accept().unwrap();
        let r2 = read_http_from_stream(&mut s2);
        seen_srv.lock().unwrap().push(r2);
        send_http(
            &mut s2,
            "503 Service Unavailable",
            &[],
            r#"{"error_code":"OVERLOADED","error":"retry"}"#,
        );
        // Attempt 3: 200 SUCCEEDED
        let (mut s3, _) = listener.accept().unwrap();
        let r3 = read_http_from_stream(&mut s3);
        seen_srv.lock().unwrap().push(r3);
        send_http(
            &mut s3,
            "200 OK",
            &[],
            r#"{"job_id":"retry-ok","state":"SUCCEEDED","total_rows":3}"#,
        );
    });

    let mut cfg = FlockClientConfig::new(format!("http://{addr}"));
    cfg.retry_base_delay = Duration::from_millis(1);
    cfg.retry_max_delay = Duration::from_millis(5);
    cfg.max_transient_retries = 3;
    let client = HttpFlockClient::new(cfg)?.with_tenant(Some("explicit-gw".into()));
    let rec = client.submit(&FlockJobRequest {
        sql: "SELECT 1".into(),
        tenant_id: Some("gooseflow-p0".into()),
        ..Default::default()
    })?;
    srv.join().unwrap();
    assert_eq!(rec.job_id, "retry-ok");
    let reqs = seen_tenants.lock().unwrap();
    assert_eq!(reqs.len(), 3);
    for r in reqs.iter() {
        assert!(r.contains("X-Goose-Tenant: explicit-gw"), "{r}");
    }

    // 2. max_poll_rounds = 2 cancels after exactly 2 polls instead of looping 150 times!
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let poll_count = Arc::new(Mutex::new(0usize));
    let poll_srv = Arc::clone(&poll_count);
    let srv2 = thread::spawn(move || {
        // Submit -> RUNNING
        let (mut s0, _) = listener2.accept().unwrap();
        let _ = read_http_from_stream(&mut s0);
        send_http(
            &mut s0,
            "202 Accepted",
            &[],
            r#"{"job_id":"j2","state":"RUNNING"}"#,
        );
        // 2 polls -> still RUNNING
        for _ in 0..2 {
            let (mut sp, _) = listener2.accept().unwrap();
            let req = read_http_from_stream(&mut sp);
            assert!(req.starts_with("GET /api/v1/jobs/j2?wait_ms="));
            *poll_srv.lock().unwrap() += 1;
            send_http(
                &mut sp,
                "200 OK",
                &[],
                r#"{"job_id":"j2","state":"RUNNING"}"#,
            );
        }
        // Cancel -> DELETE
        let (mut sc, _) = listener2.accept().unwrap();
        let req = read_http_from_stream(&mut sc);
        assert!(req.starts_with("DELETE /api/v1/jobs/j2 HTTP/1.1"), "{req}");
        send_http(
            &mut sc,
            "200 OK",
            &[],
            r#"{"job_id":"j2","state":"CANCELLED"}"#,
        );
    });

    let mut cfg2 = FlockClientConfig::new(format!("http://{addr2}"));
    cfg2.max_poll_rounds = 2;
    cfg2.poll_wait_ms = 10;
    let client2 = HttpFlockClient::new(cfg2)?;
    let err = client2
        .submit_and_wait(&FlockJobRequest {
            sql: "SELECT 1".into(),
            ..Default::default()
        })
        .unwrap_err();
    srv2.join().unwrap();
    assert_eq!(*poll_count.lock().unwrap(), 2);
    assert!(
        err.to_string().contains("did not reach terminal state"),
        "{err}"
    );

    // 3. Exhausted 429 retries surfaces structured error_code; CRLF in tenant_id is rejected.
    let listener3 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr3 = listener3.local_addr().unwrap();
    let srv3 = thread::spawn(move || {
        for _ in 0..2 {
            let (mut s, _) = listener3.accept().unwrap();
            let _ = read_http_from_stream(&mut s);
            send_http(
                &mut s,
                "429 Too Many Requests",
                &[],
                r#"{"error_code":"QUOTA_EXCEEDED","error":"too many jobs"}"#,
            );
        }
    });
    let mut cfg3 = FlockClientConfig::new(format!("http://{addr3}"));
    cfg3.max_transient_retries = 1;
    cfg3.retry_base_delay = Duration::from_millis(1);
    cfg3.retry_max_delay = Duration::from_millis(2);
    let client3 = HttpFlockClient::new(cfg3)?;
    let err3 = client3
        .submit(&FlockJobRequest {
            sql: "SELECT 1".into(),
            ..Default::default()
        })
        .unwrap_err();
    srv3.join().unwrap();
    assert!(err3.to_string().contains("QUOTA_EXCEEDED"), "{err3}");

    assert!(
        client3
            .submit(&FlockJobRequest {
                sql: "SELECT 1".into(),
                tenant_id: Some("bad\r\nX-Evil: 1".into()),
                ..Default::default()
            })
            .is_err()
    );
    Ok(())
}

#[test]
fn goose_toml_and_goose_connect_and_token_precedence() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let xdg_goose = dir.path().join("xdg").join("goose");
    std::fs::create_dir_all(&xdg_goose).unwrap();

    // Write both legacy config.toml and modern goose.toml (with server-only sections).
    std::fs::write(
        xdg_goose.join("config.toml"),
        "[client]\nconnection = \"legacy\"\n[connection.legacy]\nendpoint = \"http://legacy:8080\"\n",
    )
    .unwrap();
    std::fs::write(
        xdg_goose.join("goose.toml"),
        r#"
[client]
connect = "https://default.goose.internal:8443"
format = "table"

[execution]
threads = 8

[server]
http = "0.0.0.0:8080"

[auth]
token_file = "/etc/goose/server.token"

[connection.prod]
endpoint = "https://prod.goose.internal:8443"

[connection.prod_with_tok]
endpoint = "https://prod2.goose.internal:8443"
bearer_token = "per-conn-tok"
"#,
    )
    .unwrap();

    let xdg_str = dir.path().join("xdg").to_string_lossy().into_owned();
    let tok_file = dir.path().join("cli.token");
    std::fs::write(&tok_file, "tok-from-cli-file\n").unwrap();
    let env_tok_file = dir.path().join("env.token");
    std::fs::write(&env_tok_file, "tok-from-env-file\n").unwrap();

    // 1. goose.toml takes precedence over config.toml when present, ignoring
    //    [execution]/[server]/[auth].
    let resolved_path = resolve_client_config_path_with_env(None, None, Some(&xdg_str), None);
    assert_eq!(resolved_path, Some(xdg_goose.join("goose.toml")));
    let parsed_cfg =
        parse_client_config(&std::fs::read_to_string(xdg_goose.join("goose.toml")).unwrap())?;
    assert_eq!(
        parsed_cfg.default_connect(),
        Some("https://default.goose.internal:8443")
    );

    // 2. [client].connect direct HTTPS URL + GOOSE_TOKEN applies cleanly.
    let def = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            allow_default_connection: true,
            ..Default::default()
        },
        &env_map(&[
            ("XDG_CONFIG_HOME", &xdg_str),
            ("GOOSE_TOKEN", "ambient-tok"),
        ]),
    )?
    .expect("default connect URL should resolve");
    assert_eq!(def.endpoint, "https://default.goose.internal:8443");
    assert_eq!(def.bearer_token.as_deref(), Some("ambient-tok"));

    // 3. GOOSE_CONNECT = "prod" (named connection without its own token) inherits GOOSE_TOKEN_FILE!
    let prod = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            allow_default_connection: true,
            ..Default::default()
        },
        &env_map(&[
            ("XDG_CONFIG_HOME", &xdg_str),
            ("GOOSE_CONNECT", "prod"),
            ("GOOSE_TOKEN_FILE", env_tok_file.to_str().unwrap()),
        ]),
    )?
    .expect("GOOSE_CONNECT named connection should resolve");
    assert_eq!(prod.endpoint, "https://prod.goose.internal:8443");
    assert_eq!(prod.bearer_token.as_deref(), Some("tok-from-env-file"));
    assert_eq!(prod.connection_name.as_deref(), Some("prod"));

    // 4. Per-connection token overrides ambient GOOSE_TOKEN.
    let prod2 = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_connect: Some("prod_with_tok"),
            allow_default_connection: true,
            ..Default::default()
        },
        &env_map(&[
            ("XDG_CONFIG_HOME", &xdg_str),
            ("GOOSE_TOKEN", "ambient-tok"),
        ]),
    )?
    .expect("prod_with_tok should resolve");
    assert_eq!(prod2.bearer_token.as_deref(), Some("per-conn-tok"));

    // 5. Explicit --token / --token-file overrides per-connection token and GOOSE_TOKEN, and
    //    uppercase URL schemes (`HTTPS://`, `HTTP://`) are recognized as direct endpoints.
    let upper_scheme = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_connect: Some("HTTPS://upper.goose.internal:8443"),
            explicit_token: Some("tok-upper"),
            ..Default::default()
        },
        &env_map(&[]),
    )?
    .expect("uppercase HTTPS:// connect should resolve as direct URL");
    assert_eq!(upper_scheme.endpoint, "HTTPS://upper.goose.internal:8443");
    assert_eq!(upper_scheme.bearer_token.as_deref(), Some("tok-upper"));
    assert_eq!(upper_scheme.connection_name, None);

    let with_cli_file = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_connect: Some("prod_with_tok"),
            explicit_token_file: Some(&tok_file),
            allow_default_connection: true,
            ..Default::default()
        },
        &env_map(&[
            ("XDG_CONFIG_HOME", &xdg_str),
            ("GOOSE_TOKEN", "ambient-tok"),
        ]),
    )?
    .unwrap();
    assert_eq!(
        with_cli_file.bearer_token.as_deref(),
        Some("tok-from-cli-file")
    );

    let with_cli_tok = resolve_flock_connection_with_env(
        &FlockConnectionRequest {
            explicit_connect: Some("https://direct.example.com"),
            explicit_token: Some("direct-secret"),
            ..Default::default()
        },
        &env_map(&[]),
    )?
    .unwrap();
    assert_eq!(with_cli_tok.endpoint, "https://direct.example.com");
    assert_eq!(with_cli_tok.bearer_token.as_deref(), Some("direct-secret"));

    // 6. Negative: conflicting --connect + --endpoint or --token + --token-file fail clearly.
    assert!(
        resolve_flock_connection_with_env(
            &FlockConnectionRequest {
                explicit_connect: Some("https://a"),
                explicit_endpoint: Some("https://b"),
                ..Default::default()
            },
            &env_map(&[])
        )
        .is_err()
    );
    assert!(
        resolve_flock_connection_with_env(
            &FlockConnectionRequest {
                explicit_connect: Some("https://a"),
                explicit_token: Some("a"),
                explicit_token_file: Some(&tok_file),
                ..Default::default()
            },
            &env_map(&[])
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn single_file_models_support_upstream_macro_and_downstream_catalog_views() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let models_file = dir.path().join("models.sql");
    std::fs::write(
        &models_file,
        r#"
        CREATE VIEW v_up AS SELECT id, uid, amt FROM raw_orders WHERE amt > 0;

        CREATE FLOW TABLE ft_from_view FRESHNESS = '1m' AS
            SELECT id, amt FROM v_up;

        CREATE FLOW TABLE clean_orders FRESHNESS = '1m' AS
            SELECT id, uid, amt FROM raw_orders WHERE amt > 0;

        CREATE VIEW v_down_1 AS
            SELECT uid, SUM(amt) AS total FROM clean_orders GROUP BY uid;

        CREATE VIEW v_down_2 AS
            SELECT uid, total FROM v_down_1 WHERE total > 100;
        "#,
    )
    .unwrap();

    let (models, views) = load_model_decls_from_path(&models_file)?;
    assert_eq!(models.len(), 2);
    assert_eq!(
        views.iter().map(|v| v.name.as_str()).collect::<Vec<_>>(),
        vec!["v_up", "v_down_1", "v_down_2"]
    );
    // Upstream macro view was inlined into ft_from_view; clean_orders remains incremental.
    let ft_v = models.iter().find(|m| m.name == "ft_from_view").unwrap();
    assert_eq!(ft_v.source_names(), vec!["raw_orders"]);
    assert!(!ft_v.capability.incremental_supported);
    let ft_clean = models.iter().find(|m| m.name == "clean_orders").unwrap();
    assert!(ft_clean.capability.incremental_supported);

    // Negative: a Flow Table cannot reference a downstream view that depends on a Flow Table.
    let bad_file = dir.path().join("bad.sql");
    std::fs::write(
        &bad_file,
        r#"
        CREATE FLOW TABLE ft1 FRESHNESS = '1m' AS SELECT id FROM raw_orders;
        CREATE VIEW v_mid AS SELECT id FROM ft1;
        CREATE FLOW TABLE ft2 FRESHNESS = '1m' AS SELECT id FROM v_mid;
        "#,
    )
    .unwrap();
    let err = load_model_decls_from_path(&bad_file).unwrap_err();
    assert!(err.to_string().contains("downstream view"), "{err}");

    // End-to-end controller tick:
    // - Tick 1 (raw_orders missing): downstream views v_down_1/v_down_2 wait until clean_orders
    //   commits!
    // - Tick 2 (raw_orders committed): Flow Tables commit FIRST, then v_down_1/v_down_2 publish
    //   AFTER!
    let wh_root = dir.path().join("wh");
    std::fs::create_dir_all(&wh_root).unwrap();
    let s3_wh = Arc::new(gooseflow_flock::S3CasWarehouse::local(
        &wh_root, "lake", "default",
    )?);
    let ctrl = FlockController::new(CascadeOrchestrator {
        executor: InMemoryFlockExecutor::default(),
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_views(views)
    .with_warehouse_store(WarehouseStore::S3Cas(Arc::clone(&s3_wh)));

    let mut catalog = BTreeMap::from([(
        "raw_orders".to_owned(),
        TableCatalogState {
            current_snapshot_id: None,
            ..Default::default()
        },
    )]);
    let r1 = ctrl.run_tick(
        1,
        &["raw_orders"],
        &models,
        &mut catalog,
        10_000,
        &FlockControlOptions::default(),
    )?;
    assert!(r1.executed.is_empty());
    // Only v_up (independent of Flow Tables) published; v_down_1/v_down_2 deferred!
    assert_eq!(
        r1.published_views,
        vec![("v_up".to_owned(), ViewPublishOutcome::Created)]
    );

    // Tick 2: raw_orders arrives -> both Flow Tables commit -> v_down_1 & v_down_2 publish AFTER!
    catalog.get_mut("raw_orders").unwrap().current_snapshot_id = Some(10);
    let r2 = ctrl.run_tick(
        2,
        &["raw_orders"],
        &models,
        &mut catalog,
        20_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r2.executed.len(), 2);
    assert!(
        r2.published_views
            .iter()
            .any(|(name, o)| name == "v_down_1" && *o == ViewPublishOutcome::Created)
    );
    assert!(
        r2.published_views
            .iter()
            .any(|(name, o)| name == "v_down_2" && *o == ViewPublishOutcome::Created)
    );
    // Verify execution ordering: Flow Table publish jobs preceded downstream view CREATE VIEW jobs.
    let submitted = ctrl.orchestrator.executor.submitted.lock().unwrap();
    let ft_idx = submitted
        .iter()
        .position(|j| j.sql.contains("clean_orders") && j.sql.contains("CREATE OR REPLACE TABLE"))
        .unwrap();
    let view_idx = submitted
        .iter()
        .rposition(|j| j.sql.contains("CREATE OR REPLACE VIEW") && j.sql.contains("v_down_1"))
        .unwrap();
    assert!(
        ft_idx < view_idx,
        "views must publish after Flow Tables commit"
    );
    Ok(())
}

#[test]
fn watch_isolates_expired_watermark_and_exposes_prometheus_metrics() -> Result<()> {
    let models = gooseflow_flock::parse_models_sql(
        r#"
        CREATE FLOW TABLE strict_expired REFRESH_MODE = INCREMENTAL FRESHNESS = '1s' AS
            SELECT id, v FROM src_a WHERE v > 0;
        CREATE FLOW TABLE strict_child REFRESH_MODE = INCREMENTAL FRESHNESS = '1s' AS
            SELECT id, v FROM strict_expired;
        CREATE FLOW TABLE healthy_inc REFRESH_MODE = INCREMENTAL FRESHNESS = '1s' AS
            SELECT id, v FROM src_b WHERE v > 0;
        "#,
    )?;

    let mut catalog = BTreeMap::from([
        (
            "src_a".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                last_transition: UpstreamTransition::IncrementalDelta,
                schema_columns: vec!["id".into(), "v".into()],
                all_snapshot_ids: BTreeSet::from([15, 20]),
                ..Default::default()
            },
        ),
        (
            "src_b".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(30),
                last_transition: UpstreamTransition::IncrementalDelta,
                schema_columns: vec!["id".into(), "v".into()],
                all_snapshot_ids: BTreeSet::from([25, 30]),
                ..Default::default()
            },
        ),
        (
            "strict_expired".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(9),
                upstream_watermarks: BTreeMap::from([("src_a".to_owned(), 10)]),
                query_hash: Some(models[0].query_hash()),
                last_refresh_ms: Some(1_000),
                ..Default::default()
            },
        ),
        (
            "healthy_inc".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(19),
                upstream_watermarks: BTreeMap::from([("src_b".to_owned(), 25)]),
                query_hash: Some(models[2].query_hash()),
                last_refresh_ms: Some(1_000),
                ..Default::default()
            },
        ),
    ]);

    // Without isolation (one-shot `plan`/`up`), expired watermark still fails loudly.
    assert!(build_cascade_plan(&["src_a", "src_b"], &models, &catalog).is_err());

    // With isolation (`--watch`), strict_expired is isolated while healthy_inc refreshes!
    let iso_plan = build_cascade_plan_with_options(&["src_a", "src_b"], &models, &catalog, true)?;
    let w_expired = iso_plan
        .waves
        .iter()
        .find(|w| w.table == "strict_expired")
        .unwrap();
    let w_child = iso_plan
        .waves
        .iter()
        .find(|w| w.table == "strict_child")
        .unwrap();
    let w_healthy = iso_plan
        .waves
        .iter()
        .find(|w| w.table == "healthy_inc")
        .unwrap();
    assert_eq!(w_expired.blocker.as_deref(), Some("expired_watermark"));
    assert!(w_expired.isolated_error.is_some());
    assert_eq!(
        w_child.blocker.as_deref(),
        Some("upstream_expired_watermark")
    );
    assert_eq!(w_healthy.mode.mode, CascadeMode::IncrementalDelta);

    // Wire WatchMetrics + MetricsServer and verify /healthz, /readyz, /metrics before & after tick.
    let metrics = WatchMetrics::new();
    let srv = MetricsServer::start("127.0.0.1:0", Arc::clone(&metrics))?;
    let addr = srv.local_addr();

    let http_get = |method: &str, path: &str| -> String {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        write!(
            s,
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).unwrap();
        out
    };

    assert!(http_get("GET", "/healthz").starts_with("HTTP/1.1 200 OK"));
    assert!(http_get("GET", "/readyz").starts_with("HTTP/1.1 503 Service Unavailable"));
    assert!(http_get("POST", "/metrics").starts_with("HTTP/1.1 405 Method Not Allowed"));
    assert!(http_get("GET", "/nope").starts_with("HTTP/1.1 404 Not Found"));

    let ctrl = FlockController::new(CascadeOrchestrator {
        executor: InMemoryFlockExecutor::default(),
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_metrics(Arc::clone(&metrics));

    let mut persisted_error = None;
    let report = ctrl.run_tick_with_commit_hook(
        1,
        &["src_a", "src_b"],
        &models,
        &mut catalog,
        10_000,
        &FlockControlOptions {
            isolate_incremental_errors: true,
            ..Default::default()
        },
        |state| {
            if let Some(err) = state
                .get("strict_expired")
                .and_then(|s| s.last_run.as_ref())
                .and_then(|r| r.error.clone())
            {
                persisted_error = Some(err);
            }
            Ok(())
        },
    )?;

    assert_eq!(report.executed.len(), 1);
    assert_eq!(report.executed[0].table, "healthy_inc");
    assert!(
        persisted_error
            .as_deref()
            .is_some_and(|e| e.contains("expired")),
        "expected expired watermark persisted error, got: {persisted_error:?}"
    );

    assert!(http_get("GET", "/readyz").starts_with("HTTP/1.1 200 OK"));
    let metrics_resp = http_get("GET", "/metrics");
    assert!(
        metrics_resp.starts_with("HTTP/1.1 200 OK"),
        "{metrics_resp}"
    );
    assert!(
        metrics_resp.contains("text/plain; version=0.0.4; charset=utf-8"),
        "{metrics_resp}"
    );
    assert!(
        metrics_resp.contains("gooseflow_ticks_total 1"),
        "{metrics_resp}"
    );
    assert!(
        metrics_resp.contains(r#"gooseflow_model_error_total{model="strict_expired"} 1"#),
        "{metrics_resp}"
    );
    assert!(
        metrics_resp.contains(
            r#"gooseflow_model_refresh_total{model="healthy_inc",mode="incremental_delta"} 1"#
        ),
        "{metrics_resp}"
    );
    assert!(
        metrics_resp.contains(r#"gooseflow_model_refresh_lag_ms{model="healthy_inc"} 0"#),
        "{metrics_resp}"
    );
    assert!(
        metrics_resp.contains(r#"gooseflow_model_wave_duration_ms{model="healthy_inc"}"#),
        "{metrics_resp}"
    );

    srv.shutdown();
    Ok(())
}

#[test]
fn scopeql_flow_tables_views_ivm_classification_and_snapshot_pinning() -> Result<()> {
    // 1. Linear Filter + Project (with and without explicit SELECT) -> Incremental SelectFilter
    let ft_filter = parse_flow_table(
        "CREATE FLOW TABLE clean_orders FRESHNESS = '1m' AS \
         FROM raw_orders WHERE amt > 0 SELECT id, uid, amt;",
    )?;
    assert_eq!(ft_filter.capability.kind, QueryKind::SelectFilter);
    assert!(ft_filter.capability.incremental_supported);
    assert_eq!(ft_filter.source_names(), vec!["raw_orders"]);
    assert!(
        ft_filter
            .query_sql
            .starts_with("SELECT id, uid, amt FROM raw_orders WHERE amt > 0")
    );

    let ft_bare = parse_flow_table(
        "CREATE FLOW TABLE active_orders FRESHNESS = '1m' AS \
         FROM raw_orders WHERE status = 'active';",
    )?;
    assert_eq!(ft_bare.capability.kind, QueryKind::SelectFilter);
    assert!(ft_bare.capability.incremental_supported);
    assert_eq!(
        ft_bare.query_sql,
        "SELECT * FROM raw_orders WHERE status = 'active'"
    );

    // 2. Linear Group-By Aggregate -> Incremental LinearAggregate
    let ft_agg = parse_flow_table(
        "CREATE FLOW TABLE user_totals FRESHNESS = '1m' AS \
         FROM clean_orders WHERE amt > 10 \
         GROUP BY uid AGGREGATE SUM(amt) AS total, COUNT(*) AS cnt;",
    )?;
    assert_eq!(ft_agg.capability.kind, QueryKind::LinearAggregate);
    assert!(ft_agg.capability.incremental_supported);
    assert_eq!(ft_agg.source_names(), vec!["clean_orders"]);
    assert_eq!(
        ft_agg.query_sql,
        "SELECT uid, SUM(amt) AS total, COUNT(*) AS cnt FROM clean_orders WHERE amt > 10 GROUP BY uid"
    );

    // 3. Linear Inner Equi-Join -> Incremental EquiJoin
    let ft_join = parse_flow_table(
        "CREATE FLOW TABLE enriched_orders FRESHNESS = '1m' AS \
         FROM clean_orders o JOIN customers c ON o.uid = c.id \
         WHERE o.amt > 0 SELECT o.id, o.amt, c.tier;",
    )?;
    assert_eq!(ft_join.capability.kind, QueryKind::EquiJoin);
    assert!(ft_join.capability.incremental_supported);
    assert_eq!(ft_join.source_names(), vec!["clean_orders", "customers"]);

    // 4. Direct AST classification on raw ScopeQL (without flow table desugaring)
    for (sql, expected) in [
        (
            "FROM orders WHERE amt > 0 SELECT id, amt",
            QueryKind::SelectFilter,
        ),
        (
            "FROM orders GROUP BY uid AGGREGATE SUM(amt) AS s",
            QueryKind::LinearAggregate,
        ),
        (
            "FROM a JOIN b ON a.id = b.id SELECT a.id, b.v",
            QueryKind::EquiJoin,
        ),
        (
            "FROM a SELECT id UNION ALL FROM b SELECT id",
            QueryKind::UnionAll,
        ),
    ] {
        let q = parse_select_query(sql)?;
        let cap = classify_query_ast(&q);
        assert_eq!(cap.kind, expected, "sql={sql}, cap={cap:?}");
        assert!(cap.incremental_supported, "sql={sql}");
    }

    // 5. Multi-stage / complex ScopeQL falls back cleanly to FullOnly while preserving native
    //    ScopeQL, exact source dependencies, and AT (VERSION => ...) snapshot pinning!
    let complex_cases = [
        (
            "FROM clean_orders WHERE amt > 0 GROUP BY uid AGGREGATE SUM(amt) AS total WHERE total > 100 ORDER BY total DESC LIMIT 10",
            vec!["clean_orders"],
        ),
        (
            "FROM clean_orders SELECT id, amt * 2 AS doubled WHERE doubled > 10",
            vec!["clean_orders"],
        ),
        (
            "FROM clean_orders WHERE id > 0 JOIN customers c ON clean_orders.uid = c.id SELECT clean_orders.id, c.tier",
            vec!["clean_orders", "customers"],
        ),
        (
            "FROM clean_orders GROUP BY uid WITHIN GROUP ORDER BY id DESC WINDOW ROW_NUMBER() AS rn WHERE rn = 1",
            vec!["clean_orders"],
        ),
        (
            "FROM clean_orders DISTINCT ON (uid) BY id DESC",
            vec!["clean_orders"],
        ),
        (
            "FROM quotes q ASOF JOIN trades t ON q.sym = t.sym AND q.ts >= t.ts SELECT q.sym, t.price",
            vec!["quotes", "trades"],
        ),
    ];
    for (sql, expected_srcs) in complex_cases {
        let q = parse_select_query(sql)?;
        let srcs: Vec<String> = extract_sources_from_query(&q)
            .into_iter()
            .map(|s| s.table)
            .collect();
        assert_eq!(srcs, expected_srcs, "sql={sql}");
        let cap = classify_query_ast(&q);
        assert_eq!(cap.kind, QueryKind::FullOnly, "sql={sql}");
        assert!(!cap.incremental_supported, "sql={sql}");
    }

    // Verify full-refresh snapshot pinning on a complex multi-stage ScopeQL Flow Table!
    let ft_top = parse_flow_table(
        "CREATE FLOW TABLE top_users FRESHNESS = '1m' AS \
         FROM clean_orders WHERE amt > 0 GROUP BY uid AGGREGATE SUM(amt) AS total \
         WHERE total > 100 ORDER BY total DESC LIMIT 10;",
    )?;
    assert_eq!(ft_top.capability.kind, QueryKind::FullOnly);
    assert!(ft_top.query_sql.starts_with("FROM clean_orders"));
    let cat = BTreeMap::from([(
        "clean_orders".to_owned(),
        TableCatalogState {
            current_snapshot_id: Some(42),
            ..Default::default()
        },
    )]);
    let plan = build_cascade_plan(&["clean_orders"], &[ft_top], &cat)?;
    assert_eq!(plan.waves[0].mode.mode, CascadeMode::Full);
    assert!(
        plan.waves[0]
            .sql
            .contains("clean_orders AT (VERSION => 42)"),
        "expected AT (VERSION => 42) in pinned ScopeQL: {}",
        plan.waves[0].sql
    );

    // 6. ScopeQL CREATE VIEW downstream of a ScopeQL Flow Table in one file!
    let bundle = r#"
        CREATE FLOW TABLE clean_orders FRESHNESS = '1m' AS
            FROM raw_orders WHERE amt > 0 SELECT id, uid, amt;
        CREATE OR REPLACE VIEW top_users_v AS
            FROM clean_orders GROUP BY uid AGGREGATE SUM(amt) AS total ORDER BY total DESC LIMIT 5;
    "#;
    let decls = parse_model_decls(bundle)?;
    assert_eq!(decls.len(), 2);
    let view = parse_view(
        "CREATE OR REPLACE VIEW v_scope AS FROM clean_orders WHERE amt > 50 SELECT id, amt;",
    )?;
    assert_eq!(view.source_names(), vec!["clean_orders"]);

    // 7. Negative ScopeQL syntax cases rejected cleanly.
    for bad in [
        "FROM orders |> WHERE amt > 0",
        "FROM WHERE amt > 0",
        "FROM orders WITHIN GROUP ORDER BY id",
        "FROM orders GROUP BY ALL WINDOW ROW_NUMBER() AS rn",
    ] {
        assert!(
            parse_select_query(bad).is_err(),
            "expected invalid ScopeQL `{bad}` to fail"
        );
    }
    Ok(())
}

#[test]
fn iceberg_rest_catalog_loads_commits_lineage_and_publishes_views() -> Result<()> {
    let initial_meta = json!({
        "format-version": 2,
        "table-uuid": "11111111-2222-3333-4444-555555555555",
        "location": "s3://wh/public/orders",
        "last-sequence-number": 1,
        "last-updated-ms": 1_700_000_000_000i64,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "amt", "required": false, "type": "long"}
            ]
        }],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"goose.managed_by": "gooseflow"},
        "current-snapshot-id": 55,
        "snapshots": [{
            "snapshot-id": 55,
            "sequence-number": 1,
            "timestamp-ms": 1_700_000_000_000i64,
            "manifest-list": "s3://wh/public/orders/metadata/snap-55.avro",
            "summary": {"operation": "append"}
        }],
        "snapshot-log": [{"timestamp-ms": 1_700_000_000_000i64, "snapshot-id": 55}],
        "metadata-log": []
    });

    let state = Arc::new(Mutex::new((
        "s3://wh/public/orders/metadata/v1.metadata.json".to_owned(),
        initial_meta,
        Vec::<String>::new(),
    )));
    let state_srv = Arc::clone(&state);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        // Expect 5 HTTP calls:
        // 1. GET /v1/config?warehouse=demo
        // 2. GET /v1/pfx/namespaces/public/tables/orders (load_table_metadata)
        // 3. GET /v1/pfx/namespaces/public/tables/orders (advance_watermark load)
        // 4. GET /v1/pfx/namespaces/public/tables/orders (RestCatalog::compare_and_swap reload)
        // 5. POST /v1/pfx/namespaces/public/tables/orders (RestCatalog::compare_and_swap commit)
        // 6. GET /v1/pfx/namespaces/public/views/v_rest (RestCatalog::load_view -> 404)
        for _ in 0..6 {
            let (mut s, _) = listener.accept().unwrap();
            let req = read_http_from_stream(&mut s);
            assert!(
                req.contains("Authorization: Bearer rest-tok")
                    || req.contains("authorization: Bearer rest-tok"),
                "expected bearer token on REST request: {req}"
            );
            let first = req.lines().next().unwrap_or("");
            let mut guard = state_srv.lock().unwrap();
            guard.2.push(first.to_owned());
            if first.starts_with("GET /v1/config") {
                send_http(
                    &mut s,
                    "200 OK",
                    &[],
                    r#"{"defaults":{},"overrides":{"prefix":"pfx"}}"#,
                );
            } else if first.starts_with("GET /v1/pfx/namespaces/public/tables/orders") {
                let body = json!({
                    "metadata-location": guard.0,
                    "metadata": guard.1,
                })
                .to_string();
                send_http(&mut s, "200 OK", &[], &body);
            } else if first.starts_with("POST /v1/pfx/namespaces/public/tables/orders") {
                let (_, raw_body) = req.split_once("\r\n\r\n").unwrap();
                let payload: Value = serde_json::from_str(raw_body).unwrap();
                let updates = payload["updates"].as_array().unwrap();
                let set_props = updates
                    .iter()
                    .find(|u| u["action"] == "set-properties")
                    .expect("expected set-properties REST update");
                for (k, v) in set_props["updates"].as_object().unwrap() {
                    guard.1["properties"][k] = v.clone();
                }
                guard.0 = "s3://wh/public/orders/metadata/v2.metadata.json".to_owned();
                let body = json!({
                    "metadata-location": guard.0,
                    "metadata": guard.1,
                })
                .to_string();
                send_http(&mut s, "200 OK", &[], &body);
            } else if first.starts_with("GET /v1/pfx/namespaces/public/views/v_rest") {
                send_http(
                    &mut s,
                    "404 Not Found",
                    &[],
                    r#"{"error":{"message":"not found","type":"NoSuchViewException","code":404}}"#,
                );
            } else {
                panic!("unexpected REST request: {first}");
            }
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let gf = dir.path().join("Goosefile.toml");
    std::fs::write(
        &gf,
        format!(
            r#"
[defaults]
catalog = "rest.public"

[auth.rest_tok]
type = "bearer"
token = {{ literal = "rest-tok" }}

[catalogs.rest]
type = "iceberg_rest"
uri = "http://127.0.0.1:{}"
warehouse = "demo"
auth = "rest_tok"
read_only = false
"#,
            addr.port()
        ),
    )
    .unwrap();

    let store = load_warehouse_store_from_goosefile(&gf)?;
    let meta = store
        .load_table_metadata("rest.public.orders")?
        .expect("REST table should load");
    assert_eq!(meta["current-snapshot-id"].as_i64(), Some(55));

    // Advance watermark metadata through RestCatalog::compare_and_swap!
    let wms = BTreeMap::from([("raw.orders".to_owned(), 77i64)]);
    store.advance_watermark_metadata("rest.public.orders", 55, &wms, &wms, "deadbeef01234567")?;

    // Publish view through RestCatalog (ViewCatalog)!
    let view = parse_view(
        "CREATE OR REPLACE VIEW rest.public.v_rest AS SELECT id FROM rest.public.orders;",
    )?;
    let exec = InMemoryFlockExecutor::default();
    let WarehouseStore::Registry(reg) = &store else {
        panic!("expected registry store");
    };
    let outcomes = reg
        .route("rest.public.v_rest", true)?
        .publish_views(&[view], &exec)?;
    assert_eq!(
        outcomes,
        vec![("rest.public.v_rest".to_owned(), ViewPublishOutcome::Created)]
    );

    server.join().unwrap();
    let final_state = state.lock().unwrap();
    assert_eq!(
        final_state.1["properties"]["gooseflow.upstream_watermarks"],
        "raw.orders=77"
    );
    assert_eq!(
        final_state.1["properties"]["gooseflow.lineage_snapshot_id"],
        "55"
    );

    // Negative: read-only iceberg_rest blocks writes; non-loopback http:// rejected.
    let bad_http = dir.path().join("bad_http.toml");
    std::fs::write(
        &bad_http,
        "[catalogs.r]\ntype = \"iceberg_rest\"\nuri = \"http://remote.example.com:8181\"\n",
    )
    .unwrap();
    assert!(load_warehouse_store_from_goosefile(&bad_http).is_err());

    let ro_gf = dir.path().join("ro.toml");
    std::fs::write(
        &ro_gf,
        format!(
            "[catalogs.r]\ntype = \"iceberg_rest\"\nuri = \"http://127.0.0.1:{}\"\nread_only = true\n",
            addr.port()
        ),
    )
    .unwrap();
    let ro_store = load_warehouse_store_from_goosefile(&ro_gf)?;
    let WarehouseStore::Registry(ro_reg) = &ro_store else {
        panic!("expected registry");
    };
    assert!(ro_reg.route("r.public.orders", true).is_err());

    let _ = Path::new(".");
    Ok(())
}

#[test]
fn goose_iceberg_workspace_ssot_includes_profiles_and_summary_keys() -> Result<()> {
    // 1. Canonical health summary keys come directly from goose-iceberg-spec SSOT.
    assert_eq!(
        gooseflow_flock::HEALTH_SMALL_DATA_FILES_PROP,
        goose_iceberg_spec::SUMMARY_SMALL_DATA_FILES
    );
    assert_eq!(
        gooseflow_flock::HEALTH_PUFFIN_DV_FILES_PROP,
        goose_iceberg_spec::SUMMARY_PUFFIN_DV_FILES
    );
    assert_eq!(
        gooseflow_flock::HEALTH_DELETE_ROW_RATIO_PROP,
        goose_iceberg_spec::SUMMARY_DELETE_ROW_RATIO
    );
    assert_eq!(
        gooseflow_flock::HEALTH_UNCLUSTERED_BYTES_PROP,
        goose_iceberg_spec::SUMMARY_UNCLUSTERED_BYTES
    );

    // 2. Recursive `include = [...]` + relative path anchoring + `[profiles.<name>]` supporting
    //    `remove = true`, `auth = "none"`, `aws_chain.internal = true`, and `iceberg_rest`
    //    `sigv4_region`/`sigv4_service`.
    let dir = tempfile::tempdir().unwrap();
    let shared_dir = dir.path().join("shared");
    std::fs::create_dir_all(&shared_dir).unwrap();
    std::fs::write(
        shared_dir.join("base.toml"),
        r#"
version = 1

[defaults]
catalog = "lake.public"

[auth.prod_aws]
type = "aws_chain"
internal = true
region = "us-east-1"

[auth.s3_tables]
type = "aws_chain"
region = "us-west-2"

[catalogs.lake]
type = "iceberg"
uri = "s3://prod-bucket/wh"
auth = "prod_aws"
read_only = true

[catalogs.s3t]
type = "iceberg_rest"
uri = "https://s3tables.us-west-2.amazonaws.com/iceberg"
auth = "s3_tables"
sigv4_region = "us-west-2"
sigv4_service = "s3tables"

[catalogs.legacy]
type = "directory"
uri = "./legacy_dir"
"#,
    )
    .unwrap();

    let root_gf = dir.path().join("Goosefile.toml");
    std::fs::write(
        &root_gf,
        r#"
version = 1
include = ["shared/base.toml"]

[profiles.local.catalogs.lake]
uri = "./local_wh"
auth = "none"
read_only = false

[profiles.local.catalogs.legacy]
remove = true

[profiles.local.catalogs.s3t]
remove = true
"#,
    )
    .unwrap();

    // Base profile composes `include = ["shared/base.toml"]` and preserves sigv4 + internal auth.
    let base = gooseflow_flock::load_goosefile_spec_with_profile(&root_gf, None)?;
    assert!(base.catalogs.contains_key("lake"));
    assert!(base.catalogs.contains_key("s3t"));
    assert!(base.catalogs.contains_key("legacy"));
    // Relative URI in `shared/base.toml` anchored to `shared/legacy_dir`!
    let legacy_uri = base.catalogs["legacy"].uri().expect("directory uri");
    assert!(
        Path::new(legacy_uri).ends_with(Path::new("shared/legacy_dir")),
        "expected included relative uri anchored under shared/, got {legacy_uri}"
    );
    assert!(matches!(
        &base.auth["prod_aws"],
        gooseflow_flock::loader::GoosefileAuthSpec::AwsChain { internal: true, .. }
    ));
    assert!(matches!(
        &base.catalogs["s3t"],
        gooseflow_flock::loader::GoosefileCatalogSpec::IcebergRest {
            sigv4_region: Some(r),
            sigv4_service: Some(s),
            ..
        } if r == "us-west-2" && s == "s3tables"
    ));

    // `local` profile removes `legacy` and `s3t`, clears `auth = "none"` on `lake`, and flips
    // `lake` to writable local `./local_wh` anchored to root_gf's directory.
    let local = gooseflow_flock::load_goosefile_spec_with_profile(&root_gf, Some("local"))?;
    assert!(!local.catalogs.contains_key("legacy"));
    assert!(!local.catalogs.contains_key("s3t"));
    assert_eq!(local.catalogs["lake"].auth(), None);
    assert!(!local.catalogs["lake"].is_read_only());
    assert!(local.catalogs["lake"].uri().unwrap().ends_with("local_wh"));

    // 3. Negative cases: include cycle rejected; sigv4 on non-AWS auth rejected; unknown profile
    //    rejected.
    let cyc_a = dir.path().join("cyc_a.toml");
    let cyc_b = dir.path().join("cyc_b.toml");
    std::fs::write(&cyc_a, "include = [\"cyc_b.toml\"]\n").unwrap();
    std::fs::write(&cyc_b, "include = [\"cyc_a.toml\"]\n").unwrap();
    let cyc_err = gooseflow_flock::load_goosefile_spec_with_profile(&cyc_a, None).unwrap_err();
    assert!(
        cyc_err.to_string().to_ascii_lowercase().contains("cycle"),
        "expected include cycle error, got: {cyc_err}"
    );

    let bad_sigv4 = dir.path().join("bad_sigv4.toml");
    std::fs::write(
        &bad_sigv4,
        r#"
[auth.tok]
type = "bearer"
token = { literal = "abc" }

[catalogs.r]
type = "iceberg_rest"
uri = "https://rest.example.com"
auth = "tok"
sigv4_region = "us-east-1"
"#,
    )
    .unwrap();
    let sigv4_err =
        gooseflow_flock::load_goosefile_spec_with_profile(&bad_sigv4, None).unwrap_err();
    assert!(
        sigv4_err.to_string().contains("SigV4"),
        "expected SigV4 auth error, got: {sigv4_err}"
    );

    assert!(gooseflow_flock::load_goosefile_spec_with_profile(&root_gf, Some("missing")).is_err());
    Ok(())
}

#[test]
fn goosefile_cas_catalog_type_parses_resolves_and_opens_warehouse() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let local_wh = dir.path().join("local_wh");
    std::fs::create_dir_all(&local_wh).unwrap();

    let gf = dir.path().join("Goosefile.toml");
    std::fs::write(
        &gf,
        r#"
version = 1

[defaults]
catalog = "lake.public"

[auth.lake_s3]
type = "s3"
region = "us-east-1"
endpoint = "http://127.0.0.1:9000"
url_style = "path"
access_key_id = { env = "TEST_CAS_AK" }
secret_access_key = { env = "TEST_CAS_SK" }

[catalogs.lake]
type = "cas"
uri = "./local_wh"
read_only = false

[profiles.prod.catalogs.lake]
type = "cas"
uri = "s3://company-lake/curated"
auth = "lake_s3"
read_only = true
"#,
    )
    .unwrap();

    // 1. Default profile resolves local `type = "cas"` catalog, host-bound posture, and opens local
    //    CAS warehouse (creating `_catalog/catalog_meta.json` on view publication).
    let local_spec = gooseflow_flock::load_goosefile_spec_with_profile(&gf, None)?;
    assert!(gooseflow_flock::loader::goosefile_has_host_bound_resources(
        &local_spec
    ));
    assert_eq!(
        gooseflow_flock::loader::goosefile_warehouse_read_only(&local_spec)?,
        Some(("lake".to_owned(), false))
    );
    assert_eq!(
        gooseflow_flock::loader::view_scope(&local_spec)?,
        Some(("lake".to_owned(), "public".to_owned()))
    );
    let store = load_warehouse_store_from_goosefile(&gf)?;
    assert!(store.load_table_metadata("lake.public.orders")?.is_none());

    // 2. `prod` profile overlay with `type = "cas"` resolves remote S3-CAS config + credentials.
    let prod_spec = gooseflow_flock::load_goosefile_spec_with_profile(&gf, Some("prod"))?;
    assert_eq!(
        gooseflow_flock::loader::goosefile_warehouse_read_only(&prod_spec)?,
        Some(("lake".to_owned(), true))
    );
    let (s3_cfg, creds) = gooseflow_flock::loader::resolve_goosefile_s3_config_with_env(
        &prod_spec,
        dir.path(),
        &|k| match k {
            "TEST_CAS_AK" => Some("ak-cas".to_owned()),
            "TEST_CAS_SK" => Some("sk-cas".to_owned()),
            _ => None,
        },
    )?
    .expect("expected s3 cas config for prod profile");
    assert_eq!(s3_cfg.warehouse, "s3://company-lake/curated");
    assert_eq!(s3_cfg.namespace, "public");
    assert_eq!(s3_cfg.catalog_alias.as_deref(), Some("lake"));
    assert_eq!(s3_cfg.region.as_deref(), Some("us-east-1"));
    assert_eq!(s3_cfg.path_style, Some(true));
    let creds = creds.expect("static s3 credentials");
    assert_eq!(creds.access_key_id.as_deref(), Some("ak-cas"));
    assert_eq!(creds.secret_access_key.as_deref(), Some("sk-cas"));

    // 3. Negative guard: unknown field under `type = "cas"` fails closed.
    let bad_gf = dir.path().join("BadGoosefile.toml");
    std::fs::write(
        &bad_gf,
        r#"
[catalogs.lake]
type = "cas"
uri = "./local_wh"
bogus_option = true
"#,
    )
    .unwrap();
    assert!(gooseflow_flock::load_goosefile_spec_with_profile(&bad_gf, None).is_err());

    Ok(())
}

#[test]
fn rest_warehouse_refreshes_expired_and_401_revoked_oauth2_tokens() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let table_meta = json!({
        "format-version": 2,
        "table-uuid": "22222222-3333-4444-8555-666666666666",
        "location": "s3://wh/public/orders",
        "last-sequence-number": 1,
        "last-updated-ms": 1_700_000_000_000i64,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"goose.managed_by": "gooseflow"},
        "current-snapshot-id": 12,
        "snapshots": [{
            "snapshot-id": 12,
            "sequence-number": 1,
            "timestamp-ms": 1_700_000_000_000i64,
            "manifest-list": "s3://wh/public/orders/metadata/snap-12.avro",
            "summary": {"operation": "append"},
            "schema-id": 0
        }]
    });
    let table_resp = serde_json::to_string(&json!({
        "metadata-location": "s3://wh/public/orders/metadata/v1.metadata.json",
        "metadata": table_meta,
    }))
    .unwrap();

    let seen_tokens = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_srv = Arc::clone(&seen_tokens);
    let server = thread::spawn(move || {
        let mut oauth_issue = 0u32;
        let mut table_gets = 0u32;
        // Sequence:
        // 1. POST /oauth/token -> tok-1 (expires_in: 0)
        // 2. GET /v1/pfx/namespaces/public/tables/orders (Bearer tok-1) -> 200
        // 3. POST /oauth/token -> tok-2 (expires_in: 3600)   [expired tok-1 refreshed!]
        // 4. GET /v1/pfx/namespaces/public/tables/orders (Bearer tok-2) -> 200
        // 5. GET /v1/pfx/namespaces/public/tables/orders (Bearer tok-2) -> 401 [revoked!]
        // 6. POST /oauth/token -> tok-3 (expires_in: 3600)   [401 cleared cache!]
        // 7. GET /v1/pfx/namespaces/public/tables/orders (Bearer tok-3) -> 200
        for _ in 0..7 {
            let (mut s, _) = listener.accept().unwrap();
            let raw = read_http_from_stream(&mut s);
            let first = raw.lines().next().unwrap_or("");
            if first.starts_with("POST /oauth/token") {
                oauth_issue += 1;
                let (tok, exp) = match oauth_issue {
                    1 => ("tok-1", 0u64),
                    2 => ("tok-2", 3600u64),
                    _ => ("tok-3", 3600u64),
                };
                let body = format!(r#"{{"access_token":"{tok}","expires_in":{exp}}}"#);
                send_http(&mut s, "200 OK", &[], &body);
            } else if first.starts_with("GET /v1/pfx/namespaces/public/tables/orders") {
                table_gets += 1;
                let auth_hdr = raw
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                    .map(|l| l.split_once(':').unwrap().1.trim().to_owned())
                    .unwrap_or_default();
                seen_srv.lock().unwrap().push(auth_hdr.clone());
                if table_gets == 3 {
                    // Simulate server-side early revocation of tok-2 -> 401 triggers refresh +
                    // retry.
                    send_http(&mut s, "401 Unauthorized", &[], r#"{"error":"revoked"}"#);
                } else {
                    send_http(&mut s, "200 OK", &[], &table_resp);
                }
            } else {
                panic!("unexpected request: {first}");
            }
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let gf = dir.path().join("Goosefile.toml");
    std::fs::write(
        &gf,
        format!(
            r#"
[defaults]
catalog = "rest.public"

[auth.oauth]
type = "oauth2"
token_url = "http://127.0.0.1:{port}/oauth/token"
client_id = {{ literal = "cid" }}
client_secret = {{ literal = "csec" }}

[catalogs.rest]
type = "iceberg_rest"
uri = "http://127.0.0.1:{port}"
prefix = "pfx"
auth = "oauth"
read_only = false
"#,
            port = addr.port()
        ),
    )
    .unwrap();

    let store = load_warehouse_store_from_goosefile(&gf)?;
    // Call 1: fetches tok-1 (expires_in: 0).
    assert_eq!(
        store.load_table_metadata("rest.public.orders")?.unwrap()["current-snapshot-id"].as_i64(),
        Some(12)
    );
    // Call 2: tok-1 is expired -> refreshes to tok-2 (expires_in: 3600).
    assert_eq!(
        store.load_table_metadata("rest.public.orders")?.unwrap()["current-snapshot-id"].as_i64(),
        Some(12)
    );
    // Call 3: reuses cached tok-2 -> gets 401 -> clears cache, fetches tok-3, retries -> 200!
    assert_eq!(
        store.load_table_metadata("rest.public.orders")?.unwrap()["current-snapshot-id"].as_i64(),
        Some(12)
    );

    server.join().unwrap();
    assert_eq!(
        *seen_tokens.lock().unwrap(),
        vec![
            "Bearer tok-1".to_owned(),
            "Bearer tok-2".to_owned(),
            "Bearer tok-2".to_owned(),
            "Bearer tok-3".to_owned(),
        ]
    );
    Ok(())
}
