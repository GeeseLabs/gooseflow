# GooseFlow Examples

This directory contains runnable examples for both the Flock Client CLI (`gooseflow flock`) and the offline discrete-event scheduler simulator (`gooseflow simulate`).

## 1. Validate Models & Run Offline Simulation (No Server Required)

```bash
# Validate the cascading Flow Table DAG and IVM operator classification
gooseflow flock validate examples/models.sql --goosefile examples/Goosefile

# Run the offline discrete-event capacity and freshness simulator
gooseflow simulate examples/scenario.json
```

## 2. End-to-End Flow Table Pipeline Against `goose serve`

Start a local `goose serve` instance pointing at `examples/warehouse`:

```bash
mkdir -p examples/warehouse
goose serve --http 127.0.0.1:8080 --insecure-no-auth --no-config --allow-local-paths examples/warehouse
```

Seed the base `orders` Iceberg table:

```bash
curl -sf -X POST http://127.0.0.1:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "CREATE TABLE orders USING ICEBERG AS SELECT CAST(1 AS BIGINT) AS id, CAST(10 AS BIGINT) AS uid, CAST(120 AS BIGINT) AS amt UNION ALL SELECT CAST(2 AS BIGINT), CAST(10 AS BIGINT), CAST(45 AS BIGINT)",
    "wait_ms": 5000
  }'
```

Validate workspace, inspect the plan, materialize all Flow Tables, and inspect status (prefer `Goosefile.toml` + `client.toml` as in `examples/iceberg-s3/`; legacy `--warehouse examples/warehouse.json` remains supported behind a deprecation warning):

```bash
gooseflow flock validate examples/models.sql --goosefile examples/Goosefile --endpoint http://127.0.0.1:8080
gooseflow flock plan examples/models.sql --warehouse examples/warehouse.json
gooseflow flock up examples/models.sql --warehouse examples/warehouse.json --catalog-state /tmp/gooseflow-state.json --endpoint http://127.0.0.1:8080
gooseflow flock status examples/models.sql --warehouse examples/warehouse.json --catalog-state /tmp/gooseflow-state.json
```

Append new rows and run an incremental reconciliation tick:

```bash
curl -sf -X POST http://127.0.0.1:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "INSERT INTO orders SELECT CAST(3 AS BIGINT) AS id, CAST(20 AS BIGINT) AS uid, CAST(250 AS BIGINT) AS amt",
    "wait_ms": 5000
  }'

gooseflow flock control examples/models.sql --warehouse examples/warehouse.json --catalog-state /tmp/gooseflow-state.json --endpoint http://127.0.0.1:8080 --once --force
```

Operator interventions (`pause`, `recompute`, `resume`):

```bash
gooseflow flock pause examples/models.sql clean_orders --reason maintenance --catalog-state /tmp/gooseflow-state.json
gooseflow flock recompute examples/models.sql clean_orders --cascade --catalog-state /tmp/gooseflow-state.json
gooseflow flock resume examples/models.sql clean_orders --catalog-state /tmp/gooseflow-state.json
```

## 3. Serverless `iceberg-s3` End-to-End Pipeline (No Catalog Server)

See [examples/iceberg-s3/README.md](iceberg-s3/README.md) for the complete zero-catalog-server setup connecting PostgreSQL 16, Postberg (`iceberg-s3`), GooseFlow (`FLOW TABLE` + `CHECK`/`ASSERT`), and GooseDB over S3 or MinIO.
