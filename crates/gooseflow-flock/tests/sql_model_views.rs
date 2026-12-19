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
use std::time::Duration;

use gooseflow_flock::FlowTableModel;
use gooseflow_flock::FreshnessSpec;
use gooseflow_flock::ModelDecl;
use gooseflow_flock::Result;
use gooseflow_flock::SourceReference;
use gooseflow_flock::parse_model_decls;
use gooseflow_flock::parse_models_sql;
use gooseflow_flock::parse_view;
use gooseflow_flock::resolve_transitive_sources;
use gooseflow_flock::topological_order_models;
use gooseflow_flock::validate_model_dag;

#[test]
fn parses_mixed_views_and_flow_tables_with_comments_and_casing() -> Result<()> {
    let sql = r#"
        -- Leading comment about the model bundle
        /* Block comment with /* nested */ commentary */
        create view active_orders as
            SELECT id, customer_id, amount
            FROM raw_orders
            WHERE status = 'active' AND note <> '-- not a comment';

        CREATE OR REPLACE VIEW analytics."Daily Revenue" AS
            SELECT customer_id, SUM(amount) AS revenue
            FROM active_orders
            GROUP BY customer_id;

        CREATE FLOW TABLE customer_rollup
            FRESHNESS = '5 minutes'
        AS
            SELECT d.customer_id, d.revenue, c.tier
            FROM analytics."Daily Revenue" d
            INNER JOIN customers c ON d.customer_id = c.id
    "#;

    let decls = parse_model_decls(sql)?;
    assert_eq!(decls.len(), 3);

    let v1 = decls[0].as_view().expect("first decl should be a view");
    assert_eq!(v1.name, "active_orders");
    assert!(!v1.or_replace);
    assert_eq!(v1.source_names(), vec!["raw_orders"]);
    assert_eq!(v1.query_hash.len(), 16);

    let v2 = decls[1].as_view().expect("second decl should be a view");
    assert_eq!(v2.name, "analytics.Daily Revenue");
    assert!(v2.or_replace);
    assert_eq!(v2.source_names(), vec!["active_orders"]);

    let ft = decls[2]
        .as_flow_table()
        .expect("third decl should be a flow table");
    assert_eq!(ft.name, "customer_rollup");
    assert_eq!(
        ft.freshness,
        FreshnessSpec::Duration(Duration::from_secs(300))
    );
    assert_eq!(
        ft.source_names(),
        vec!["analytics.Daily Revenue", "customers"]
    );

    let transitive = resolve_transitive_sources(&decls)?;
    assert_eq!(transitive["active_orders"], vec!["raw_orders"]);
    assert_eq!(transitive["analytics.Daily Revenue"], vec!["raw_orders"]);
    assert_eq!(
        transitive["customer_rollup"],
        vec!["customers", "raw_orders"]
    );

    Ok(())
}

#[test]
fn parses_quoted_identifiers_ctes_unions_and_constant_views() -> Result<()> {
    let sql = r#"
        CREATE VIEW "as" AS SELECT 1 AS constant_col;
        CREATE OR REPLACE VIEW "my;view" AS
            WITH filtered AS (SELECT id FROM orders WHERE id > 0)
            SELECT id FROM filtered;
        CREATE VIEW "esc""name" AS
            (SELECT id FROM orders) UNION ALL (SELECT id FROM archive_orders);
        CREATE VIEW "analytics"."Clean ""Orders""" AS
            SELECT id FROM "esc""name";
    "#;

    let decls = parse_model_decls(sql)?;
    assert_eq!(decls.len(), 4);

    assert_eq!(decls[0].name(), "as");
    assert!(decls[0].sources().is_empty());

    assert_eq!(decls[1].name(), "my;view");
    assert!(decls[1].as_view().unwrap().or_replace);
    // CTE name `filtered` must not leak into extracted external sources.
    assert_eq!(decls[1].source_names(), vec!["orders"]);

    assert_eq!(decls[2].name(), "esc\"name");
    assert_eq!(decls[2].source_names(), vec!["orders", "archive_orders"]);

    assert_eq!(decls[3].name(), "analytics.Clean \"Orders\"");
    assert_eq!(decls[3].source_names(), vec!["esc\"name"]);

    let transitive = resolve_transitive_sources(&decls)?;
    assert!(transitive["as"].is_empty());
    assert_eq!(
        transitive["analytics.Clean \"Orders\""],
        vec!["archive_orders", "orders"]
    );

    Ok(())
}

#[test]
fn view_query_hash_is_normalized_and_sensitive_to_logic_changes() -> Result<()> {
    let v1 = parse_view("CREATE VIEW v AS SELECT id, amt FROM orders;")?;
    let v2 = parse_view(
        "CREATE OR REPLACE VIEW v AS   select  id,\n  amt -- inline comment\nfrom orders  ",
    )?;
    let v3 = parse_view("CREATE VIEW v AS SELECT id, amt FROM orders WHERE amt > 0;")?;

    assert_eq!(v1.query_hash, v2.query_hash);
    assert_ne!(v1.query_hash, v3.query_hash);
    assert_eq!(
        v1.sources,
        vec![SourceReference {
            table: "orders".to_owned(),
            alias: None,
        }]
    );
    Ok(())
}

#[test]
fn rejects_invalid_view_queries_and_unsupported_clauses() {
    let invalid_views = [
        // Non-SELECT / mutating bodies
        "CREATE VIEW v AS INSERT INTO orders VALUES (1)",
        "CREATE VIEW v AS UPDATE orders SET amt = 0",
        "CREATE VIEW v AS DELETE FROM orders",
        "CREATE VIEW v AS DROP TABLE orders",
        "CREATE VIEW v AS CREATE TABLE t (id INT)",
        "CREATE VIEW v AS VALUES (1, 2)",
        // Multi-statement injection
        "CREATE VIEW v AS SELECT id FROM orders; DROP TABLE orders",
        // Syntax errors
        "CREATE VIEW v AS SELECT FROM orders",
        "CREATE VIEW v AS SELECT id FROM orders WHERE (",
        "CREATE VIEW v AS SELECT 'unterminated FROM orders",
        "CREATE VIEW v AS /* unterminated comment SELECT id FROM orders",
        "CREATE VIEW v AS ;",
        "CREATE VIEW v SELECT id FROM orders",
        "CREATE VIEW AS SELECT id FROM orders",
        "CREATE VIEW \"\" AS SELECT id FROM orders",
        "CREATE VIEW 123 AS SELECT id FROM orders",
        "CREATE VIEW a..b AS SELECT id FROM orders",
        "CREATE VIEW a. AS SELECT id FROM orders",
        "CREATE VIEW .a AS SELECT id FROM orders",
        // Unsupported view clauses
        "CREATE TEMPORARY VIEW v AS SELECT id FROM orders",
        "CREATE TEMP VIEW v AS SELECT id FROM orders",
        "CREATE MATERIALIZED VIEW v AS SELECT id FROM orders",
        "CREATE VIEW IF NOT EXISTS v AS SELECT id FROM orders",
        "CREATE VIEW v (id, amt) AS SELECT id, amt FROM orders",
        "CREATE VIEW v FRESHNESS = '1m' AS SELECT id FROM orders",
        "CREATE VIEW v WITH (security_invoker = true) AS SELECT id FROM orders",
        "CREATE VIEW v AS SELECT id FROM orders WITH CHECK OPTION",
        "CREATE OR VIEW v AS SELECT id FROM orders",
    ];

    for bad in invalid_views {
        assert!(
            parse_view(bad).is_err(),
            "expected parse_view to reject: `{bad}`"
        );
        assert!(
            parse_model_decls(bad).is_err(),
            "expected parse_model_decls to reject: `{bad}`"
        );
    }

    // Empty / comment-only input and non-model DDL
    for bad_file in [
        "",
        "   -- just a comment\n ; ; ",
        "/* only a block comment */",
        "CREATE TABLE raw_t (id INT);",
        "SELECT 1;",
    ] {
        assert!(
            parse_model_decls(bad_file).is_err(),
            "expected parse_model_decls to reject: `{bad_file}`"
        );
    }
}

#[test]
fn rejects_duplicate_model_names_across_views_and_flow_tables() {
    let cases = [
        // View + View (case-insensitive)
        "CREATE VIEW foo AS SELECT id FROM orders;
         CREATE VIEW FOO AS SELECT id FROM orders;",
        // Flow Table + View (case-insensitive)
        "CREATE FLOW TABLE shared_name FRESHNESS = '1m' AS SELECT id FROM orders;
         CREATE VIEW SHARED_NAME AS SELECT id FROM orders;",
        // View + Flow Table (quoted vs unquoted)
        "CREATE VIEW \"metrics\" AS SELECT id FROM orders;
         CREATE FLOW TABLE metrics FRESHNESS = '1m' AS SELECT id FROM orders;",
    ];

    for sql in cases {
        let err = parse_model_decls(sql).expect_err("expected duplicate model name error");
        let msg = format!("{err:?}").to_ascii_lowercase();
        assert!(
            msg.contains("duplicate"),
            "expected duplicate error message, got: {msg}"
        );
    }
}

#[test]
fn validates_mixed_dag_topological_order_and_transitive_sources() -> Result<()> {
    // Declared in reverse dependency order to ensure topological sorting resolves
    // upstream views and flow tables before downstream consumers.
    let sql = r#"
        CREATE FLOW TABLE final_kpi FRESHNESS = '1m' AS
            SELECT a.id, b.total
            FROM middle_view a
            INNER JOIN agg_ft b ON a.id = b.id;

        CREATE VIEW middle_view AS
            SELECT id FROM base_view;

        CREATE FLOW TABLE agg_ft FRESHNESS = '1m' AS
            SELECT id, SUM(amt) AS total
            FROM base_view
            GROUP BY id;

        CREATE VIEW base_view AS
            SELECT o.id, o.amt
            FROM Orders o
            INNER JOIN customers c ON o.cid = c.id;
    "#;

    let decls = parse_model_decls(sql)?;
    // Original declaration order preserved in parse_model_decls output.
    let decl_names: Vec<&str> = decls.iter().map(ModelDecl::name).collect();
    assert_eq!(
        decl_names,
        vec!["final_kpi", "middle_view", "agg_ft", "base_view"]
    );

    // Topological order must place every dependency before its consumer.
    let ordered = topological_order_models(&decls)?;
    let pos: BTreeMap<&str, usize> = ordered
        .iter()
        .enumerate()
        .map(|(idx, d)| (d.name(), idx))
        .collect();
    assert!(pos["base_view"] < pos["middle_view"]);
    assert!(pos["base_view"] < pos["agg_ft"]);
    assert!(pos["middle_view"] < pos["final_kpi"]);
    assert!(pos["agg_ft"] < pos["final_kpi"]);

    // Transitive base sources expand through both views and flow tables and
    // deduplicate diamond branches cleanly.
    let transitive = resolve_transitive_sources(&decls)?;
    assert_eq!(transitive["base_view"], vec!["customers", "Orders"]);
    assert_eq!(transitive["middle_view"], vec!["customers", "Orders"]);
    assert_eq!(transitive["agg_ft"], vec!["customers", "Orders"]);
    assert_eq!(transitive["final_kpi"], vec!["customers", "Orders"]);

    Ok(())
}

#[test]
fn rejects_direct_and_mutual_cycles_naming_the_cycle() {
    // 1. Direct self-cycle on a view
    let err = parse_model_decls("CREATE VIEW self_v AS SELECT id FROM self_v;")
        .expect_err("expected self-cycle error");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("self_v -> self_v"),
        "expected cycle path `self_v -> self_v`, got: {msg}"
    );

    // 2. Direct self-cycle on a flow table
    let err =
        parse_model_decls("CREATE FLOW TABLE self_ft FRESHNESS = '1m' AS SELECT id FROM self_ft;")
            .expect_err("expected self-cycle error");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("self_ft -> self_ft"),
        "expected cycle path `self_ft -> self_ft`, got: {msg}"
    );

    // 3. Mutual cycle between a view and a flow table (case-insensitive reference)
    let err = parse_model_decls(
        "CREATE VIEW v_alpha AS SELECT id FROM FT_BETA;
         CREATE FLOW TABLE ft_beta FRESHNESS = '1m' AS SELECT id FROM v_alpha;",
    )
    .expect_err("expected mutual cycle error");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("v_alpha -> ft_beta -> v_alpha"),
        "expected cycle path `v_alpha -> ft_beta -> v_alpha`, got: {msg}"
    );

    // 4. 3-node cycle reached via an acyclic downstream consumer `leaf`
    let err = parse_model_decls(
        "CREATE FLOW TABLE leaf FRESHNESS = '1m' AS SELECT id FROM node_a;
         CREATE VIEW node_a AS SELECT id FROM node_b;
         CREATE FLOW TABLE node_b FRESHNESS = '1m' AS SELECT id FROM node_c;
         CREATE VIEW node_c AS SELECT id FROM node_a;",
    )
    .expect_err("expected 3-node cycle error");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("node_a -> node_b -> node_c -> node_a"),
        "expected exact cycle `node_a -> node_b -> node_c -> node_a`, got: {msg}"
    );
    assert!(
        !msg.contains("leaf ->"),
        "non-cycle prefix `leaf` should not appear in reported cycle: {msg}"
    );

    // 5. Direct `validate_model_dag` / `resolve_transitive_sources` check on manually built cycle
    let v1 = parse_view("CREATE VIEW x AS SELECT id FROM y;").unwrap();
    let v2 = parse_view("CREATE VIEW y AS SELECT id FROM x;").unwrap();
    let cyclic = vec![ModelDecl::View(v1), ModelDecl::View(v2)];
    assert!(validate_model_dag(&cyclic).is_err());
    assert!(topological_order_models(&cyclic).is_err());
    assert!(resolve_transitive_sources(&cyclic).is_err());
}

#[test]
fn parse_models_sql_preserves_backward_compatibility_and_rejects_views_clearly() -> Result<()> {
    // Existing flow-table-only input continues working unchanged.
    let ft_sql = r#"
        CREATE FLOW TABLE a FRESHNESS = '1m' AS SELECT id FROM orders;
        CREATE FLOW TABLE b FRESHNESS = '2m' AS SELECT id FROM a;
    "#;
    let models: Vec<FlowTableModel> = parse_models_sql(ft_sql)?;
    assert_eq!(models.len(), 2);
    assert_eq!(models[0].name, "a");
    assert_eq!(models[1].name, "b");

    // Existing flow-table cycle parsing behavior in `parse_models_sql` stays unchanged
    // (cascade planner rejects cycles for legacy callers).
    let legacy_cycle = r#"
        CREATE FLOW TABLE a FRESHNESS = '1m' AS SELECT id FROM b;
        CREATE FLOW TABLE b FRESHNESS = '1m' AS SELECT id FROM a;
    "#;
    assert_eq!(parse_models_sql(legacy_cycle)?.len(), 2);

    // Inputs containing VIEW statements must NOT be silently dropped; they produce
    // an actionable error pointing callers to `parse_model_decls`.
    let mixed_sql = r#"
        CREATE VIEW v_orders AS SELECT id FROM orders;
        CREATE FLOW TABLE ft_orders FRESHNESS = '1m' AS SELECT id FROM v_orders;
    "#;
    let err = parse_models_sql(mixed_sql).expect_err("parse_models_sql must reject VIEW");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("parse_model_decls"),
        "expected error pointing to parse_model_decls, got: {msg}"
    );

    Ok(())
}
