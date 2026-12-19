# Serverless `iceberg-s3` End-to-End Walkthrough

This walkthrough connects **PostgreSQL 16 -> Postberg (`iceberg-s3`) -> GooseFlow (`FLOW TABLE` + `CHECK`/`ASSERT`) -> GooseDB** using only an S3-compatible bucket (such as AWS S3 or MinIO) — no external REST or Glue catalog server required.

## 1. Prerequisites

Set S3 credentials in the environment (matching both `goose serve` and `gooseflow`):

```bash
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
export AWS_REGION=us-east-1
```

For a fresh local endpoint matching `Goosefile.toml`, create the bucket once
with the AWS CLI. Skip this step if the bucket already exists.

```bash
aws --endpoint-url http://127.0.0.1:9000 --region us-east-1 s3 mb s3://warehouse
```

## 2. Ingest PostgreSQL 16 into Serverless `iceberg-s3` via Postberg

Use a fresh source database with `wal_level = logical` and an existing
`postberg` login with replication privileges. In that database, run the
following as a role that can create tables and publications and grant schema
access. The columns match `models.sql`.

```sql
CREATE TABLE public.orders (id bigint PRIMARY KEY, uid bigint, amt bigint);
INSERT INTO public.orders VALUES (1, 10, 20), (2, 10, 30);
GRANT USAGE ON SCHEMA public TO postberg;
GRANT SELECT ON TABLE public.orders TO postberg;
CREATE PUBLICATION postberg_pub FOR TABLE public.orders;
```

Set the source publication to `postberg_pub` and use the same database for
the initial backfill and replication.

Configure Postberg with `destination.kind = "iceberg-s3"`, `warehouse = "s3://warehouse/postberg"`, `namespace = "public"`, and `tables = ["orders"]`, then start replication so `public.orders` commits Iceberg v3 snapshots into `s3://warehouse/postberg/_catalog/tables/public/orders.json`.

## 3. Start `goose serve` and Validate Models

Mount `Goosefile.toml` on the server via `-w` so `goose serve` resolves `{ env = "AWS_ACCESS_KEY_ID" }` / `{ env = "AWS_SECRET_ACCESS_KEY" }` on the trusted host (per-request HTTP workspace uploads intentionally disallow host env-var credential references):

```bash
goose serve -w examples/iceberg-s3/Goosefile.toml \
  --http 127.0.0.1:8080 \
  --insecure-no-auth \
  --no-config
```

Validate the Flow Table models and `Goosefile.toml` schema offline:

```bash
gooseflow flock validate examples/iceberg-s3/models.sql \
  --goosefile examples/iceberg-s3/Goosefile.toml
```

## 4. Plan, Materialize, and Continuously Reconcile Flow Tables

GooseFlow reads S3-CAS catalog coordinates directly from `Goosefile.toml` (`--goosefile`) and Flock server connections from `client.toml` (`--client-config` / `$XDG_CONFIG_HOME/goose/client.toml` + `--connection`, or `--endpoint` to override):

```bash
# Inspect live snapshots directly from S3-CAS metadata via Goosefile.toml
gooseflow flock plan examples/iceberg-s3/models.sql \
  --goosefile examples/iceberg-s3/Goosefile.toml

# Materialize all Flow Tables and commit atomic S3-CAS lineage properties
gooseflow flock up examples/iceberg-s3/models.sql \
  --goosefile examples/iceberg-s3/Goosefile.toml \
  --client-config examples/iceberg-s3/client.toml \
  --connection local \
  --catalog-state /tmp/gooseflow-s3-state.json

# Inspect freshness, snapshots, and quality-gate audit results
gooseflow flock status examples/iceberg-s3/models.sql \
  --goosefile examples/iceberg-s3/Goosefile.toml \
  --catalog-state /tmp/gooseflow-s3-state.json

# Run freshness-driven continuous reconciliation
gooseflow flock control examples/iceberg-s3/models.sql \
  --goosefile examples/iceberg-s3/Goosefile.toml \
  --client-config examples/iceberg-s3/client.toml \
  --connection local \
  --catalog-state /tmp/gooseflow-s3-state.json \
  --once --force
```

## 5. Query Published Flow Tables from GooseDB

Any GooseDB session configured with `-w examples/iceberg-s3/Goosefile.toml` reads the published Flow Tables natively with zero plugins:

```bash
goose -w examples/iceberg-s3/Goosefile.toml --no-config \
  -c "SELECT * FROM lake.public.clean_orders ORDER BY id"
goose -w examples/iceberg-s3/Goosefile.toml --no-config \
  -c "SELECT * FROM lake.public.customer_totals ORDER BY uid"
```
