-- Gold: daily sales and lost revenue by region, channel, tier (at order time) and gateway.
-- Reads use plain names resolved against the schema set by USE (a read through IDENTIFIER()
-- is not linked to the pipeline dataset); the target name stays parameterized.
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:gold_schema);

CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER(:catalog || '.' || :gold_schema || '.daily_sales')
CLUSTER BY (order_date)
COMMENT 'Daily orders, revenue, lost revenue and refunds by region, channel, tier at order time and gateway'
AS SELECT
  order_date,
  region,
  channel,
  tier_at_order                 AS tier,
  gateway,
  count(*)                      AS orders,
  count_if(is_paid)             AS paid_orders,
  count_if(is_failed)           AS failed_orders,
  count_if(payment_status IN ('unknown', 'no_payment')) AS unresolved_orders,
  count(DISTINCT customer_id)   AS customers,
  sum(revenue)                  AS revenue,
  sum(lost_revenue)             AS lost_revenue,
  sum(refunded_amount)          AS refunded_amount
FROM fact_orders
GROUP BY ALL;
