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

use gooseflow_flock::*;
#[test]
fn strict_managed_job_envelope() {
    let request = FlockJobRequest {
        sql: "SELECT 1".into(),
        tenant_id: Some("priority".into()),
        limits: JobLimits {
            timeout_ms: Some(999),
            memory_limit: Some(123),
            max_scan_bytes: Some(456),
        },
        ..Default::default()
    };
    assert_eq!(
        serde_json::to_value(request).unwrap(),
        serde_json::json!({"sql":"SELECT 1","write_origin":{"managed":"gooseflow"},"limits":{"timeout_ms":999,"memory_limit":123,"max_scan_bytes":456}})
    );
}

#[test]
fn old_table_syntax_is_rejected() {
    assert!(
        parse_models_sql("CREATE DYNAMIC TABLE x FRESHNESS='1s' AS SELECT id FROM src;").is_err()
    );
    assert!(
        parse_models_sql("CREATE FLOW TABLE x TARGET_LAG='1s' AS SELECT id FROM src;").is_err()
    );
}

#[test]
fn cancel_routes_to_submit_coordinator() -> Result<()> {
    use std::io::BufRead;
    use std::io::BufReader;
    use std::io::Read;
    use std::io::Write;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = HttpFlockClient::new(FlockClientConfig::new(
        listener.local_addr().unwrap().to_string(),
    ))?;
    let server = std::thread::spawn(move || {
        for state in ["RUNNING", "CANCELLED"] {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(&stream);
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut head).unwrap() > 0);
            }
            let size = head
                .lines()
                .find_map(|line| line.strip_prefix("Content-Length: "))
                .unwrap()
                .parse::<usize>()
                .unwrap();
            reader.read_exact(&mut vec![0; size]).unwrap();
            if state == "CANCELLED" {
                assert!(head.starts_with("DELETE /api/v1/jobs/9 HTTP/1.1"));
                assert!(head.contains("X-Goose-Coordinator-Id: worker-1"));
            }
            let body = serde_json::json!({"state":state,"job_id":9}).to_string();
            write!(stream,"HTTP/1.1 200 OK\r\nx-goose-coordinator-id: worker-1\r\nContent-Length: {}\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    let job = client.submit(&FlockJobRequest {
        sql: "SELECT 1".into(),
        ..Default::default()
    })?;
    assert_eq!(
        client.cancel(&job.job_id, None)?.state,
        FlockJobState::Cancelled
    );
    server.join().unwrap();
    Ok(())
}
