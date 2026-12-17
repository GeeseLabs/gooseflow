-- Serverless S3-CAS (`iceberg-s3`) Flow Table DAG consuming a Postberg CDC table.
-- Pairs with examples/iceberg-s3/warehouse.json and examples/iceberg-s3/Goosefile.toml.

CREATE FLOW TABLE lake.public.clean_orders
  FRESHNESS = DOWNSTREAM
  CHECK (positive_amount: amt > 0)
  ASSERT (uid IS NOT NULL) ON FAILURE WARN
AS
SELECT id, uid, amt
FROM lake.public.orders;

CREATE FLOW TABLE lake.public.customer_totals
  FRESHNESS = '1m'
AS
SELECT
  uid,
  COUNT(*) AS order_cnt,
  SUM(amt) AS total_amt
FROM lake.public.clean_orders
GROUP BY uid;
