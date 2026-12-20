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

use std::collections::BTreeMap;

use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
fn append_dummy_snapshot(
    io: &dyn ObjectIO,
    prior: &TableMetadata,
    snapshot_id: i64,
    operation: &str,
    timestamp_ms: i64,
    sql: Option<&str>,
) -> TableMetadata {
    let location = prior.json()["location"].as_str().unwrap();
    let seq = prior.json()["last-sequence-number"].as_u64().unwrap() + 1;
    let base = format!("{location}/metadata/snap-{snapshot_id}");
    let mut summary = BTreeMap::from([
        ("operation".to_owned(), operation.to_owned()),
        ("total-records".to_owned(), "10".to_owned()),
        ("added-records".to_owned(), "10".to_owned()),
    ]);
    if operation == "replace" {
        summary.insert("added-records".to_owned(), "0".to_owned());
    }
    if let Some(sql) = sql {
        for prop in [
            "gooseflow.upstream_watermarks",
            "gooseflow.root_cut",
            "gooseflow.refresh_mode",
            "gooseflow.query_hash",
        ] {
            summary.insert(
                prop.to_owned(),
                sql.split_once(&format!("'summary.{prop}' = '"))
                    .unwrap()
                    .1
                    .split_once("'")
                    .unwrap()
                    .0
                    .replace(r#"\""#, "\""),
            );
        }
    }
    let mut snap = Snapshot {
        snapshot_id,
        parent_snapshot_id: prior.current().map(|s| s.snapshot_id),
        sequence_number: seq,
        timestamp_ms,
        manifest_list: format!("{base}.list"),
        schema_id: Some(prior.schema_id()),
        summary,
        first_row_id: None,
        added_rows: None,
    };
    let data = Entry {
        path: format!("{location}/data/part-{snapshot_id}.parquet"),
        size: 32,
        snapshot: snapshot_id,
        count: 10,
        sequence: seq,
        file_sequence: seq,
        ..Entry::default()
    };
    let (m, manifest_bytes) =
        manifest::encode_manifest(prior, &snap, format!("{base}.avro"), &[data], &[], [3; 16])
            .unwrap();
    io.put(&m.manifest_path, &manifest_bytes).unwrap();
    let mut list = [m];
    manifest::allocate_list(prior, &mut snap, &mut list).unwrap();
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [5; 16]).unwrap(),
    )
    .unwrap();
    prior.with_snapshot(&snap).unwrap()
}
pub fn seed(root: &std::path::Path, table: &str, snap: i64, sql: Option<&str>) {
    let wh = gooseflow_flock::S3CasWarehouse::local(root, "lake", "default").unwrap();
    let cat = wh.catalog();
    let ns = Namespace::single("default").unwrap();
    let _ = cat.create_namespace(&ns, BTreeMap::new());
    let ident = TableIdent::new(ns, table).unwrap();
    let entry = cat.load_table(&ident).unwrap_or_else(|_| {
        let loc = cat.default_table_location(&ident).unwrap();
        let initial = TableMetadata::new(
            3,
            "11111111-2222-4333-8444-555555555555",
            &loc,
            1_700_000_000_000,
            &[
                Field::new(1, "id", "long", true),
                Field::new(2, "amt", "long", true),
                Field::new(3, "uid", "long", true),
            ],
        )
        .unwrap();
        cat.create_table(&ident, &initial).unwrap();
        cat.load_table(&ident).unwrap()
    });
    let meta = append_dummy_snapshot(
        cat.store().as_ref(),
        &entry.metadata,
        snap,
        "append",
        1700000000000 + snap,
        sql,
    );
    cat.commit_table_with_origin(
        &ident,
        &entry.etag,
        &meta,
        &goose_iceberg_catalog::WriteOrigin::managed("gooseflow"),
    )
    .unwrap();
}
