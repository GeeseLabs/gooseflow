# GooseFlow Examples

This directory contains runnable examples for both the Flock Client CLI (`gooseflow`) and the offline discrete-event scheduler simulator (`gooseflow simulate`).

Every model in these examples is standard SQL (`CREATE FLOW TABLE ... AS SELECT ... FROM ...`). ScopeQL pipeline bodies are an Experimental alternative; see [Query Language](../README.md#query-language-standard-sql-first).

## 1. Validate Models & Run Offline Simulation (No Server Required)

```bash
# Validate the cascading Flow Table DAG and IVM operator classification
gooseflow validate examples/models.sql --workspace examples/Goosefile.toml

# Run the offline discrete-event capacity and freshness simulator
gooseflow simulate examples/scenario.json
```

## 2. End-to-End Flow Table Pipeline Against `goose serve`

Start a local `goose serve` instance pointing at `examples/warehouse`:

```bash
mkdir -p examples/warehouse
goose serve --http 127.0.0.1:8080 --dev-token --no-config --allow-local-paths examples/warehouse
```

Store the temporary server token in a private file and export GOOSE_TOKEN_FILE with its path.

Seed the base `orders` Iceberg table:

```bash
curl -sf -X POST http://127.0.0.1:8080/api/v1/jobs \
  -H "Authorization: Bearer $(cat "$GOOSE_TOKEN_FILE")" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "CREATE TABLE orders USING ICEBERG AS SELECT CAST(1 AS BIGINT) AS id, CAST(10 AS BIGINT) AS uid, CAST(120 AS BIGINT) AS amt UNION ALL SELECT CAST(2 AS BIGINT), CAST(10 AS BIGINT), CAST(45 AS BIGINT)",
    "wait_ms": 5000
  }'
```

Validate the workspace, inspect the plan, materialize all Flow Tables and inspect status.

```bash
gooseflow validate examples/models.sql --workspace examples/Goosefile.toml --endpoint http://127.0.0.1:8080
gooseflow plan examples/models.sql --workspace examples/Goosefile.toml
gooseflow up examples/models.sql --workspace examples/Goosefile.toml --endpoint http://127.0.0.1:8080
gooseflow status examples/models.sql --workspace examples/Goosefile.toml
```

Append new rows and run an incremental reconciliation tick:

```bash
curl -sf -X POST http://127.0.0.1:8080/api/v1/jobs \
  -H "Authorization: Bearer $(cat "$GOOSE_TOKEN_FILE")" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "INSERT INTO orders SELECT CAST(3 AS BIGINT) AS id, CAST(20 AS BIGINT) AS uid, CAST(250 AS BIGINT) AS amt",
    "wait_ms": 5000
  }'

gooseflow up examples/models.sql --watch --workspace examples/Goosefile.toml --endpoint http://127.0.0.1:8080 --once --force
```

Operator interventions (`pause`, `recompute`, `resume`):

```bash
gooseflow pause examples/models.sql clean_orders --reason maintenance --workspace examples/Goosefile.toml
gooseflow recompute examples/models.sql clean_orders --cascade --workspace examples/Goosefile.toml
gooseflow resume examples/models.sql clean_orders --workspace examples/Goosefile.toml
```

## 3. Serverless `iceberg-s3` End-to-End Pipeline (No Catalog Server)

See [examples/iceberg-s3/README.md](iceberg-s3/README.md) for the complete zero-catalog-server setup connecting PostgreSQL 16, Postberg (`iceberg-s3`), GooseFlow (`FLOW TABLE` + `CHECK`/`ASSERT`), and GooseDB over S3 or MinIO.
