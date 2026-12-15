-- Gold: one row per order - the fact table for the semantic layer.
-- Tier, region and country come from the customer version valid at order time (SCD2 as-of join).
-- Payment outcome = status of the order's last payment attempt (refund rows are not attempts).
-- Reads use plain names resolved against the schema set by USE (a read through IDENTIFIER()
-- is not linked to the pipeline dataset); the target name stays parameterized.
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:silver_schema);

CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_orders')
CLUSTER BY (order_date, gateway)
COMMENT 'Order-level fact: amounts, payment outcome and the customer tier/region at order time'
AS WITH order_lines AS (
  SELECT
    order_id,
    any_value(customer_id) AS customer_id,
    min(order_ts)          AS order_ts,
    any_value(channel)     AS channel,
    count(*)               AS line_count,
    sum(quantity)          AS units,
    sum(amount)            AS order_amount
  FROM orders
  GROUP BY order_id
), attempts AS (
  SELECT
    order_id,
    min_by(gateway, attempt_number)                                       AS gateway,
    count(*)                                                              AS payment_attempts,
    max_by(status_clean, attempt_number)                                  AS last_attempt_status,
    count_if(status_clean = 'failed')                                     AS failed_attempts,
    count_if(failure_category = 'system')                                 AS system_failed_attempts,
    min(payment_ts)                                                       AS first_attempt_ts,
    max(latency_ms)                                                       AS max_latency_ms,
    avg(latency_ms)                                                       AS avg_latency_ms
  FROM payments
  WHERE status_clean <> 'refunded'
  GROUP BY order_id
), refunds AS (
  SELECT DISTINCT order_id
  FROM payments
  WHERE status_clean = 'refunded'
), joined AS (
  SELECT
    o.*,
    c.region,
    c.country,
    c.tier,
    a.gateway,
    a.payment_attempts,
    a.failed_attempts,
    a.system_failed_attempts,
    a.first_attempt_ts,
    a.max_latency_ms,
    a.avg_latency_ms,
    CASE
      WHEN a.order_id IS NULL                 THEN 'no_payment'
      WHEN a.last_attempt_status = 'succeeded' THEN 'paid'
      WHEN a.last_attempt_status = 'failed'    THEN 'failed'
      ELSE 'unknown'
    END                                       AS payment_status,
    r.order_id IS NOT NULL                    AS is_refunded
  FROM order_lines o
  LEFT JOIN attempts a USING (order_id)
  LEFT JOIN refunds r USING (order_id)
  LEFT JOIN customers c
    ON  o.customer_id = c.customer_id
    AND o.order_ts >= c.__START_AT
    AND (o.order_ts < c.__END_AT OR c.__END_AT IS NULL)
)
SELECT
  order_id,
  customer_id,
  order_ts,
  to_date(order_ts)                                   AS order_date,
  date_trunc('HOUR', order_ts)                        AS order_hour,
  channel,
  coalesce(region, 'unknown')                         AS region,
  country,
  coalesce(tier, 'unknown')                           AS tier_at_order,
  coalesce(gateway, 'none')                           AS gateway,
  line_count,
  units,
  order_amount,
  payment_status,
  payment_status = 'paid'                             AS is_paid,
  payment_status = 'failed'                           AS is_failed,
  is_refunded,
  coalesce(payment_attempts, 0)                       AS payment_attempts,
  coalesce(failed_attempts, 0)                        AS failed_attempts,
  coalesce(system_failed_attempts, 0)                 AS system_failed_attempts,
  first_attempt_ts,
  max_latency_ms,
  avg_latency_ms,
  CASE WHEN payment_status = 'paid'   THEN order_amount ELSE 0 END AS revenue,
  CASE WHEN payment_status = 'failed' THEN order_amount ELSE 0 END AS lost_revenue,
  CASE WHEN is_refunded               THEN order_amount ELSE 0 END AS refunded_amount
FROM joined;
