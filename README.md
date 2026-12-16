# GooseFlow

> [!WARNING]
> **Work in Progress — Early Development (Not Production Ready).**
> GooseFlow is under active construction. End-to-end Iceberg materialization, Flock protocol execution, incremental rewrite correctness, and CLI ergonomics are actively being completed and hardened. APIs, CLI flags, SQL syntax, and on-disk state formats may change without notice.

**Incremental dataflow and Dynamic Tables over Apache Iceberg.**

GooseFlow maintains declarative, continuously refreshed materialized views ("Dynamic Tables") directly on open **Apache Iceberg v2/v3** tables. It pairs a narrow, mathematically exact **DBSP Z-set incremental engine** with an automatic **cost- and operator-driven full-refresh fallback** (`REFRESH_MODE = AUTO`), closing the open-lakehouse loop:

```text
PostgreSQL / ETL  ──▶  Postberg (CDC)  ──▶  Apache Iceberg v2/v3
                                                  │
                                                  ▼
                                      GooseFlow (Dynamic Tables)
                                     [Z-Set IVM  <->  AUTO Full]
                                                  │
                                                  ▼
                                  Apache Iceberg v2/v3 Target Tables
                                                  │
                                                  ▼
                                   GooseDB / DuckDB / Spark (Zero-Plugin Read)
```

## Core Design Principles

1. **Standard Apache Iceberg Output**: Every Dynamic Table is a plain Iceberg v2/v3 table (Parquet data files with explicit field IDs + Position Delete Files / Puffin Deletion Vectors). Any Iceberg reader (`GooseDB`, `DuckDB`, `Spark`, `Trino`) reads it natively with zero custom plugins.
2. **Atomic Snapshot Watermarks**: Each target Iceberg snapshot atomically records each consumed upstream watermark (snapshot ID or `empty`) and refresh mode (`INCREMENTAL`, `FULL`, `NOOP`) in the Iceberg snapshot summary via catalog CAS.
3. **Iceberg compaction preserves logical rows**. A downstream table can skip recomputation for a compaction-only refresh when its query is compaction-invariant and its metadata remains valid. Queries that expose physical row locations require a full refresh.
4. **Hybrid `REFRESH_MODE = AUTO` (Never "DBSP Everywhere")**:
   - **Incremental DBSP Z-set path** for `Filter`, `Project`, `UNION ALL`, `COUNT`/`SUM`/`AVG` linear aggregations, and star-schema equi-joins when churn and touched-file ratio stay below the empirical crossover.
   - **Automatic Full Refresh fallback** for unsupported operators (`WINDOW`, non-retractable `MIN`/`MAX`, `TOP-K`), small tables, upstream full overwrites/truncates, or high-churn Merge-on-Read (MoR) workloads where old-row re-reads exceed full-scan cost.
5. **DT-on-DT Cascading DAGs**: Dynamic Tables can consume other Dynamic Tables in topological order through standard Iceberg snapshot lineage.

## Flock Client CLI

GooseFlow is a lightweight **Flock Client** that parses declarative `CREATE DYNAMIC TABLE` SQL models, plans DT-on-DT cascading waves with diamond-consistent root cuts and `DOWNSTREAM` lag/priority inheritance, rewrites incremental `_weight` Z-set deltas, and dispatches execution to `goose serve` (`/api/v1/jobs`).

```text
gooseflow flock validate models.sql
gooseflow flock plan models.sql --warehouse warehouse.json
gooseflow flock up models.sql --warehouse warehouse.json --endpoint http://127.0.0.1:8080 --catalog-state state.json
gooseflow flock control models.sql --warehouse warehouse.json --endpoint http://127.0.0.1:8080 --catalog-state state.json --once
gooseflow flock status models.sql --catalog-state state.json
gooseflow flock pause models.sql clean_orders --reason maintenance --catalog-state state.json
gooseflow flock recompute models.sql clean_orders --cascade --catalog-state state.json
gooseflow flock resume models.sql clean_orders --catalog-state state.json
gooseflow simulate scenario.json
```

All commands emit structured JSON to stdout and diagnostics to stderr.

### Check data before publication

```sql
CREATE DYNAMIC TABLE clean_orders TARGET_LAG = '30 seconds'
  CHECK (positive_amount: amt > 0)
  ASSERT (uid IS NOT NULL) ON FAILURE WARN
AS SELECT id, uid, amt FROM orders;
```

A predicate must evaluate to true for every row. By default, a violation or an audit error blocks publication and the affected downstream branch. Use `ON FAILURE WARN` to record a warning and publish. Checks require a full candidate and a Flock server supporting materialized job inputs. See `flock status` for counts, errors and blockers.

Use the same `--catalog-state` path for the controller and operator commands. Pausing a table also suspends its descendants. Recompute requests persist until publication succeeds. Add `--cascade` to request full refreshes of all descendants as well.

## Architecture & Roadmap

See [RFC-0001: GooseFlow Architecture](docs/rfc-0001-gooseflow-architecture.md) and [RFC-0002: Runtime Scheduling](docs/rfc-0002-capacity-and-lag-scheduling.md) for the Z-set incremental view maintenance model, Iceberg snapshot lineage watermarks, `AUTO` cost model, and offline discrete-event scheduler simulation.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
