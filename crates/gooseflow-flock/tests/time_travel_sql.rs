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

//! GooseDB canonical Iceberg time travel (`AT (VERSION => <snapshot>)`):
//! - every snapshot-pinned read GooseFlow emits uses `AT (VERSION => ...)` and never the legacy
//!   `VERSION AS OF` form, across all refresh modes, query kinds, and publish builders;
//! - model SQL accepts `AT (VERSION | TIMESTAMP | BRANCH | TAG => ...)` and rejects legacy `VERSION
//!   AS OF` / `TIMESTAMP AS OF` with a hint pointing at the canonical form.

use std::collections::BTreeMap;

use gooseflow_flock::CascadeMode;
use gooseflow_flock::QueryKind;
use gooseflow_flock::SnapshotRef;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::UpstreamTransition;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::build_direct_iceberg_publish_sql;
use gooseflow_flock::build_iceberg_publish_sql;
use gooseflow_flock::parse_flow_table;
use gooseflow_flock::pin_relation_at_version;
use gooseflow_flock::rewrite_refresh_sql;
use gooseflow_flock::sql_ast::SetExpr;
use gooseflow_flock::sql_ast::TableFactor;
use gooseflow_flock::sql_ast::TableRewrite;
use gooseflow_flock::sql_ast::parse_select_query;
use gooseflow_flock::sql_ast::rewrite_query_spans;

fn assert_canonical_pins(sql: &str, ctx: &str) {
    let upper = sql.to_ascii_uppercase();
    assert!(
        !upper.contains(" AS OF "),
        "legacy `AS OF` time travel emitted ({ctx}): {sql}"
    );
}

#[test]
fn pin_helper_formats_canonical_clause_for_ids_and_placeholders() {
    assert_eq!(
        pin_relation_at_version("lake.public.orders", 42),
        "lake.public.orders AT (VERSION => 42)"
    );
    assert_eq!(
        pin_relation_at_version("\"Mixed\".\"Case\"", i64::MAX),
        format!("\"Mixed\".\"Case\" AT (VERSION => {})", i64::MAX)
    );
    assert_eq!(
        pin_relation_at_version("mid", "${snap:mid}"),
        "mid AT (VERSION => ${snap:mid})"
    );
}

#[test]
fn every_emitted_refresh_and_publish_sql_uses_at_version() {
    let models = [
        "CREATE FLOW TABLE f FRESHNESS = '1m' AS SELECT id, amt FROM orders o WHERE amt > 0;",
        "CREATE FLOW TABLE a FRESHNESS = '1m' AS SELECT uid, SUM(amt) AS s, COUNT(*) AS c FROM orders GROUP BY uid;",
        "CREATE FLOW TABLE j FRESHNESS = '1m' AS SELECT o.id, u.tier FROM orders o JOIN users u ON o.uid = u.id;",
        "CREATE FLOW TABLE w FRESHNESS = '1m' AS SELECT id, ROW_NUMBER() OVER (PARTITION BY uid ORDER BY id) AS rn FROM orders;",
        "CREATE FLOW TABLE s FRESHNESS = '1m' AS FROM orders WHERE amt > 0 SELECT id, amt;",
    ];
    let src = |table: &str, from: Option<i64>, to: i64| SnapshotRef {
        table: table.into(),
        from_snapshot_id: from,
        to_snapshot_id: to,
        transition: UpstreamTransition::IncrementalDelta,
        source_columns: vec!["id".into(), "uid".into(), "amt".into()],
        ..Default::default()
    };
    let modes = [
        CascadeMode::Full,
        CascadeMode::AffectedPartitions,
        CascadeMode::IncrementalDelta,
        CascadeMode::IncrementalSnapshotDiff,
    ];
    for model_sql in models {
        let model = parse_flow_table(model_sql).unwrap();
        let tables = model.source_names();
        for mode in modes {
            // Unchanged, changed, initial-load and pending-upstream source windows.
            for (from, pending) in [
                (Some(10), false),
                (Some(7), false),
                (None, false),
                (Some(7), true),
            ] {
                let pinned: Vec<_> = tables.iter().map(|t| src(t, from, 10)).collect();
                let pending_upstream: Vec<String> =
                    if pending { tables.clone() } else { Vec::new() };
                let sql = rewrite_refresh_sql(&model, mode, &pinned, &pending_upstream, Some(3));
                let ctx = format!("{model_sql} mode={mode:?} from={from:?} pending={pending}");
                assert_canonical_pins(&sql, &ctx);
                if !sql.starts_with("-- NOOP") {
                    assert!(sql.contains(" AT (VERSION => "), "{ctx}: {sql}");
                }
                if pending {
                    assert!(sql.contains(" AT (VERSION => ${snap:"), "{ctx}: {sql}");
                }
            }
        }
    }

    let cols = ["id".to_owned(), "amt".to_owned()];
    for mode in modes {
        let staged = build_iceberg_publish_sql("lake.public.f", mode, Some(5), &cols).unwrap();
        assert_canonical_pins(&staged, &format!("staged publish {mode:?}"));
        let direct = build_direct_iceberg_publish_sql(
            "lake.public.f",
            mode,
            "SELECT id, amt, CAST(1 AS BIGINT) AS __gf_zset_weight FROM orders AT (VERSION => 9)",
            Some(5),
            &cols,
        )
        .unwrap();
        assert_canonical_pins(&direct, &format!("direct publish {mode:?}"));
        if matches!(
            mode,
            CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
        ) {
            assert!(
                staged.contains("lake.public.f AT (VERSION => 5)"),
                "{staged}"
            );
            assert!(
                direct.contains("lake.public.f AT (VERSION => 5)"),
                "{direct}"
            );
        }
    }
}

fn first_table_factor(sql: &str) -> (String, Option<String>, bool) {
    let query = parse_select_query(sql).unwrap_or_else(|e| panic!("`{sql}` failed: {e:?}"));
    let relation = match &query.body {
        SetExpr::Select(sel) => sel.from[0].relation.clone(),
        SetExpr::ScopePipeline(_) => {
            // ScopeQL pipelines expose sources through extraction; parsing success is the
            // contract here.
            return (String::new(), None, true);
        }
        other => panic!("unexpected query body for `{sql}`: {other:?}"),
    };
    match relation {
        TableFactor::Table {
            name,
            alias,
            has_time_travel,
            ..
        } => (name, alias, has_time_travel),
        TableFactor::Subquery { .. } => panic!("unexpected subquery for `{sql}`"),
    }
}

#[test]
fn model_sql_time_travel_accepts_at_and_rejects_legacy_as_of() {
    for (sql, alias) in [
        ("SELECT id FROM orders AT (VERSION => 5)", None),
        ("SELECT id FROM orders AT (version = 5) o", Some("o")),
        (
            "SELECT id FROM lake.public.orders AT (TIMESTAMP => TIMESTAMP '2026-01-01 00:00:00') AS o",
            Some("o"),
        ),
        ("SELECT id FROM orders AT (BRANCH => 'audit') b", Some("b")),
        ("SELECT id FROM orders AT (TAG => 'release-2026-12')", None),
    ] {
        let (name, got_alias, has_tt) = first_table_factor(sql);
        assert!(name.ends_with("orders"), "{sql}: {name}");
        assert_eq!(got_alias.as_deref(), alias, "{sql}");
        assert!(has_tt, "{sql} must be recognized as time travel");
    }
    // `at` without a following `(` is still an ordinary table alias.
    let (_, alias, has_tt) = first_table_factor("SELECT at.id FROM orders at");
    assert_eq!(alias.as_deref(), Some("at"));
    assert!(!has_tt);
    // ScopeQL (Experimental) pipelines accept the same clause.
    first_table_factor("FROM orders AT (VERSION => 3) WHERE amt > 0 SELECT id");

    for (sql, hint) in [
        ("SELECT id FROM orders VERSION AS OF 5", "AT (VERSION =>"),
        (
            "SELECT id FROM orders TIMESTAMP AS OF '2026-01-01'",
            "AT (TIMESTAMP =>",
        ),
        (
            "SELECT id FROM orders AT (SNAPSHOT => 5)",
            "VERSION, TIMESTAMP, BRANCH, or TAG",
        ),
        ("SELECT id FROM orders AT (VERSION 5)", "expected `=>`"),
        ("SELECT id FROM orders AT (VERSION => 5", ""),
        (
            "SELECT id FROM orders AT ()",
            "VERSION, TIMESTAMP, BRANCH, or TAG",
        ),
    ] {
        let err = parse_select_query(sql).expect_err(sql);
        let msg = format!("{err:?}");
        assert!(
            msg.contains(hint),
            "`{sql}` error must mention `{hint}`: {msg}"
        );
    }

    let err = parse_flow_table(
        "CREATE FLOW TABLE dt FRESHNESS = '1m' AS SELECT id FROM orders VERSION AS OF 1;",
    )
    .expect_err("legacy time travel in a model must fail validation");
    assert!(format!("{err:?}").contains("AT (VERSION =>"), "{err:?}");
}

#[test]
fn explicit_model_pin_is_authoritative_and_full_only() {
    let model = parse_flow_table(
        "CREATE FLOW TABLE enriched FRESHNESS = '1m' AS \
         SELECT o.id, d.tier FROM orders o JOIN dims AT (VERSION => 5) AS d ON o.k = d.k;",
    )
    .unwrap();
    assert_eq!(model.capability.kind, QueryKind::FullOnly);
    assert!(
        model
            .capability
            .fallback_reason
            .as_deref()
            .is_some_and(|r| r.contains("time travel")),
        "{:?}",
        model.capability
    );
    let catalog = BTreeMap::from([
        (
            "orders".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                ..Default::default()
            },
        ),
        (
            "dims".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                ..Default::default()
            },
        ),
    ]);
    let plan = build_cascade_plan(&["orders", "dims"], &[model], &catalog).unwrap();
    let sql = &plan.waves[0].sql;
    assert_eq!(plan.waves[0].mode.mode, CascadeMode::Full);
    assert!(sql.contains("orders AT (VERSION => 10) o"), "{sql}");
    assert!(sql.contains("dims AT (VERSION => 5) AS d"), "{sql}");
    assert!(
        !sql.contains("AT (VERSION => 20)"),
        "explicit pin was overridden: {sql}"
    );
    assert_eq!(sql.matches("AT (").count(), 2, "{sql}");

    // Name-only rewrites (catalog qualification) still apply to explicitly pinned relations,
    // while snapshot-pinning rewrites leave them untouched.
    let src = "SELECT id FROM orders AT (VERSION => 5) WHERE id > 0";
    let query = parse_select_query(src).unwrap();
    assert!(query.references_time_travel);
    let rewrite = |replacement: &str, keep_explicit_time_travel| {
        let rewrites = BTreeMap::from([(
            "orders".to_owned(),
            TableRewrite {
                replacement: replacement.to_owned(),
                preserve_alias: false,
                keep_explicit_time_travel,
            },
        )]);
        rewrite_query_spans(src, &query, &rewrites, None)
    };
    assert_eq!(
        rewrite("lake.public.orders", false),
        "SELECT id FROM lake.public.orders AT (VERSION => 5) WHERE id > 0"
    );
    assert_eq!(
        rewrite(&pin_relation_at_version("orders", 10), true),
        src,
        "snapshot pinning must not re-pin an explicit AT clause"
    );
    assert!(
        !parse_select_query("SELECT id FROM orders")
            .unwrap()
            .references_time_travel
    );
}
