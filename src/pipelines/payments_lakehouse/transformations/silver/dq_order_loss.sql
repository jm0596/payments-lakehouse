-- Guard: fail the update when too many orders are lost between bronze and silver.
-- Loss = distinct bronze orders that have no line left in silver.
-- Reads use plain names resolved against the schema set by USE (a read through IDENTIFIER()
-- is not linked to the pipeline dataset); the target name stays parameterized.
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:bronze_schema);

CREATE TEMPORARY VIEW bronze_order_ids AS SELECT DISTINCT order_id FROM orders;

USE SCHEMA IDENTIFIER(:silver_schema);

CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER(:catalog || '.' || :silver_schema || '.dq_order_loss') (
  CONSTRAINT order_loss_within_threshold EXPECT (order_loss_pct <= max_order_loss_pct) ON VIOLATION FAIL UPDATE
)
COMMENT 'Bronze to silver order reconciliation; the pipeline update fails if order_loss_pct exceeds max_order_loss_pct'
AS WITH b AS (
  SELECT count(*) AS n FROM bronze_order_ids
), s AS (
  SELECT count(DISTINCT order_id) AS n FROM orders
)
SELECT
  b.n                                                      AS bronze_orders,
  s.n                                                      AS silver_orders,
  b.n - s.n                                                AS lost_orders,
  coalesce(round(100.0 * (b.n - s.n) / nullif(b.n, 0), 3), 0) AS order_loss_pct,
  CAST(:max_order_loss_pct AS DOUBLE)                      AS max_order_loss_pct,
  current_timestamp()                                      AS checked_at
FROM b CROSS JOIN s;
