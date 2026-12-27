# GooseFlow

**Incremental dataflow and Flow Tables over Apache Iceberg.**

GooseFlow maintains declarative, continuously refreshed materialized views (**Flow Tables**) directly on open **Apache Iceberg v2/v3** tables. It pairs a narrow, mathematically exact **DBSP Z-set incremental engine** with an automatic **cost- and operator-driven full-refresh fallback** (`REFRESH_MODE = AUTO`), closing the open-lakehouse loop:

```text
PostgreSQL / ETL  ──▶  Postberg (CDC)  ──▶  Apache Iceberg v2/v3
                                                  │
                                                  ▼
                                        GooseFlow (Flow Tables)
                                       [Z-Set IVM  <->  AUTO Full]
                                                  │
                                                  ▼
                                   Apache Iceberg v2/v3 Target Tables
                                                  │
                                                  ▼
                                    GooseDB / DuckDB / Spark (Zero-Plugin Read)
```

## Core Design Principles

1. **Standard Apache Iceberg Output**: Every Flow Table is a plain Iceberg v2/v3 table (Parquet data files with explicit field IDs + Position Delete Files / Puffin Deletion Vectors). Any Iceberg reader ([GooseDB by GeeseLabs](https://goosedb.org), `DuckDB`, `Spark`, `Trino`) reads it natively with zero custom plugins.
2. **Atomic Snapshot Watermarks**: Each target Iceberg snapshot atomically records consumed upstream watermarks (`gooseflow.upstream_watermarks`), aligned root cut (`gooseflow.root_cut`), query fingerprint (`gooseflow.query_hash`), and refresh mode (`gooseflow.refresh_mode`) in Iceberg snapshot metadata via non-overwriting CAS.
3. **Compaction-Aware Watermark Advance**: Iceberg compaction (`operation = replace`) preserves logical rows. When every unconsumed snapshot in `(watermark, head]` is a verified pure compaction, a Flow Table advances its watermark metadata with zero compute.
4. **Hybrid `REFRESH_MODE = AUTO` (Never "DBSP Everywhere")**:
   - **Incremental DBSP Z-set path** for `Filter`, `Project`, `UNION ALL`, linear `GROUP BY` `COUNT`/`SUM` aggregations, and inner equi-joins over distinct non-floating-point sources when churn stays below threshold.
   - **Automatic Full Refresh fallback** for unsupported operators (`WINDOW`, `AVG`/`MIN`/`MAX`, `DISTINCT`, outer joins, `LIMIT`/`OFFSET`/`FETCH`, volatile functions, floating-point columns, subqueries, self-joins, `HAVING`) or high-churn full replacements.
5. **Cascading Flow Table DAGs**: Flow Tables can consume other Flow Tables in topological order with `FRESHNESS = DOWNSTREAM` inheritance and diamond `CONSISTENT_ROOT_CUT` coordination.

## Quickstart

Build the CLI from source (Rust 1.98+):

```bash
cargo build --release -p gooseflow-cli
./target/release/gooseflow --help
```

Or install it onto your `PATH`:

```bash
cargo install --path crates/gooseflow-cli
```

## Flock Client CLI

GooseFlow is a lightweight **Flock Client** that parses declarative `CREATE FLOW TABLE` SQL models, plans cascading Flow Table waves with diamond-consistent root cuts and `DOWNSTREAM` freshness/priority inheritance, rewrites incremental signed Z-set deltas, and dispatches execution to `goose serve` (`/api/v1/jobs`). It shares GooseDB's **`Goosefile.toml`** (`[auth.*]`, `[catalogs.*]`, `[defaults].use`) for both **local Iceberg warehouses** and **serverless S3-CAS (`iceberg-s3`) catalogs** powered by `GeeseLabs/goose-iceberg`, and reads Flock server connections from **`config.toml`** (`$XDG_CONFIG_HOME/goose/config.toml` or `GOOSE_CONFIG`).

```text
gooseflow validate examples/iceberg-s3/models.sql --workspace examples/iceberg-s3/Goosefile.toml
gooseflow plan examples/iceberg-s3/models.sql --workspace examples/iceberg-s3/Goosefile.toml
gooseflow up examples/iceberg-s3/models.sql --workspace examples/iceberg-s3/Goosefile.toml --connection local
gooseflow up examples/iceberg-s3/models.sql --watch --workspace examples/iceberg-s3/Goosefile.toml --connection local --once
gooseflow status examples/iceberg-s3/models.sql --workspace examples/iceberg-s3/Goosefile.toml
gooseflow pause examples/models.sql clean_orders --reason maintenance --workspace examples/Goosefile.toml
gooseflow recompute examples/models.sql clean_orders --cascade --workspace examples/Goosefile.toml
gooseflow resume examples/models.sql clean_orders --workspace examples/Goosefile.toml
gooseflow simulate examples/scenario.json
```

Choose a workspace with `-w` or `GOOSE_WORKSPACE` and an overlay with `--profile` or `GOOSE_PROFILE`. Set `GOOSE_CONFIG=examples/iceberg-s3/config.toml` for the named connection above. Mount the workspace on the server. Jobs never upload it. Use `--tenant` only with a gateway that requires a tenant header.

Without a configured endpoint or named connection, `up` starts `goose serve` on loopback when a job is due. Set `GOOSE_BIN` to override the executable. Idle ticks and offline validation need no server.

All commands emit structured JSON to stdout and diagnostics to stderr. Run `gooseflow --help`, `gooseflow --version`, or `gooseflow <subcommand> --help` for full flag details. See [examples/README.md](examples/README.md) for a local `goose serve` walkthrough, or [examples/iceberg-s3/README.md](examples/iceberg-s3/README.md) for the serverless `PostgreSQL 16 -> Postberg (iceberg-s3) -> GooseFlow -> GooseDB` end-to-end guide.

### Declarative Flow Tables & Pre-Publication Quality Checks

```sql
CREATE FLOW TABLE clean_orders
  FRESHNESS = DOWNSTREAM
  CHECK (positive_amount: amt > 0)
  ASSERT (uid IS NOT NULL) ON FAILURE WARN
AS
SELECT id, uid, amt FROM orders;

CREATE FLOW TABLE customer_totals
  FRESHNESS = '1m'
AS
SELECT uid, COUNT(*) AS order_cnt, SUM(amt) AS total_amt
FROM clean_orders
GROUP BY uid;
```

- `FRESHNESS` accepts compact durations (`'30s'`, `'1m'`, `'2h'`), long durations (`'30 seconds'`, `'1 minute'`, `'2 hours'`), or `DOWNSTREAM` (inherit tightest downstream freshness).
- `CHECK` / `ASSERT` predicates must evaluate to true for every row. By default (`ON FAILURE BLOCK`), any violation or audit error blocks publication and its downstream branch. Use `ON FAILURE WARN` to record a warning and still publish. Checked Flow Tables materialize a full candidate for audit before publishing; unchecked Flow Tables publish directly via server-side `CREATE OR REPLACE TABLE ... USING ICEBERG`.
- Use the same workspace for `up`, `control`, and operator commands (`status`, `pause`, `resume`, `recompute`). Pausing a Flow Table also fences its descendants. Recompute requests persist until publication succeeds; add `--cascade` to include all descendants.

### Query Language: Standard SQL First

Flow Table and view bodies are **standard SQL** (`SELECT ... FROM ...`, `WITH`, `JOIN`, `GROUP BY`, `UNION ALL`). Standard SQL is the default and recommended form for every model, and it is what GooseFlow sends to GooseDB.

- **Snapshot pinning**: GooseFlow pins every upstream read to an exact Iceberg snapshot with GooseDB's canonical time-travel clause, for example `SELECT id, amt FROM lake.public.orders AT (VERSION => 4821)`.
- **Explicit time travel in models**: Model SQL may read a fixed snapshot with `AT (VERSION | TIMESTAMP | BRANCH | TAG => ...)`. GooseFlow keeps that pin as written and refreshes the model with `FULL`. The legacy `VERSION AS OF` / `TIMESTAMP AS OF` forms are rejected at `validate` time with a hint to use `AT (...)`.
- **Emitted DDL**: Publication uses `CREATE OR REPLACE TABLE ... USING ICEBERG [WITH (...)] AS ...` (never `CREATE ICEBERG TABLE` or `TBLPROPERTIES`), views use `CREATE OR REPLACE VIEW ... WITH (...) AS ...`, and delegated re-clustering uses `OPTIMIZE TABLE <table>`.

#### ScopeQL Pipelines (Experimental)

> **Experimental:** ScopeQL bodies are supported and tested, but their syntax and IVM coverage may change between releases. Prefer standard SQL for production models.

A `CREATE FLOW TABLE` or `CREATE VIEW` body may also be a ScopeQL pipeline that starts with `FROM`:

```sql
CREATE FLOW TABLE clean_orders FRESHNESS = '1m' AS
  FROM orders WHERE amt > 0 SELECT id, uid, amt;
```

Linear single-stage pipelines (filter, projection, `GROUP BY ... AGGREGATE SUM/COUNT`, inner equi-joins, `UNION ALL`) are lowered to standard SQL and refresh incrementally. Multi-stage pipelines and `WINDOW`, `DISTINCT`, `SAMPLE`, or `SUMMARIZE` stages run as `FULL` refreshes.

## Architecture & Roadmap

See [RFC-0001: GooseFlow Architecture](docs/rfc-0001-gooseflow-architecture.md) and [RFC-0002: Runtime Scheduling](docs/rfc-0002-capacity-and-lag-scheduling.md) for the Z-set incremental view maintenance model, Iceberg snapshot lineage watermarks, `AUTO` cost model, and offline discrete-event scheduler simulation.

## License

Licensed under the [Elastic License 2.0 (ELv2)](LICENSE).
