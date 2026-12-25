-- Declarative cascading Flow Table DAG example.
-- Run with `gooseflow validate|plan|up|status examples/models.sql --workspace examples/Goosefile.toml`.

CREATE FLOW TABLE clean_orders
  FRESHNESS = DOWNSTREAM
  CHECK (positive_amount: amt > 0)
  ASSERT (uid IS NOT NULL) ON FAILURE WARN
AS
SELECT id, uid, amt
FROM orders
WHERE amt > 0;

CREATE FLOW TABLE customer_totals
  FRESHNESS = '1m'
AS
SELECT
  uid,
  COUNT(*) AS order_cnt,
  SUM(amt) AS total_amt
FROM clean_orders
GROUP BY uid;

CREATE FLOW TABLE high_value_orders
  FRESHNESS = '30s'
AS
SELECT id, uid, amt
FROM clean_orders
WHERE amt >= 100;
