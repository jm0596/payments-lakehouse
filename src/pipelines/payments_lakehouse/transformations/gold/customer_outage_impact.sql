-- Gold: per-customer impact of the incident window (:outage_start .. :outage_end).
-- Uses each customer's tier at order time (from fact_orders) and checks the SCD2
-- history for a downgrade within :downgrade_window_days after the outage.
-- Reads use plain names resolved against the schema set by USE (a read through IDENTIFIER()
-- is not linked to the pipeline dataset); the target name stays parameterized.
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:silver_schema);

CREATE TEMPORARY VIEW customer_versions AS SELECT * FROM customers;

USE SCHEMA IDENTIFIER(:gold_schema);

CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER(:catalog || '.' || :gold_schema || '.customer_outage_impact')
COMMENT 'Customers who ordered during the outage window: failures, lost revenue, revenue before/after and downgrades'
AS WITH params AS (
  SELECT
    CAST(:outage_start AS TIMESTAMP)        AS outage_start,
    CAST(:outage_end AS TIMESTAMP)          AS outage_end,
    CAST(:downgrade_window_days AS INT)     AS window_days
), outage_orders AS (
  SELECT
    f.customer_id,
    max_by(f.tier_at_order, f.order_ts)     AS tier_at_outage,
    max_by(f.region, f.order_ts)            AS region,
    max_by(f.country, f.order_ts)           AS country,
    count(*)                                AS outage_orders,
    count_if(f.is_failed)                   AS failed_orders,
    sum(f.failed_attempts)                  AS failed_attempts,
    sum(f.system_failed_attempts)           AS system_failed_attempts,
    sum(f.lost_revenue)                     AS lost_revenue,
    sum(f.revenue)                          AS revenue_during_outage,
    max(f.max_latency_ms)                   AS worst_latency_ms,
    concat_ws(',', sort_array(collect_set(f.gateway))) AS gateways_used
  FROM fact_orders f
  CROSS JOIN params p
  WHERE f.order_ts >= p.outage_start AND f.order_ts < p.outage_end
  GROUP BY f.customer_id
), revenue_around AS (
  SELECT
    f.customer_id,
    sum(CASE WHEN f.order_ts >= p.outage_start - make_dt_interval(30) AND f.order_ts < p.outage_start
             THEN f.revenue ELSE 0 END)                                         AS revenue_30d_before,
    sum(CASE WHEN f.order_ts >= p.outage_end AND f.order_ts < p.outage_end + make_dt_interval(p.window_days)
             THEN f.revenue ELSE 0 END)                                         AS revenue_after_window
  FROM fact_orders f
  CROSS JOIN params p
  WHERE f.customer_id IN (SELECT customer_id FROM outage_orders)
  GROUP BY f.customer_id
), tier_rank AS (
  SELECT * FROM VALUES ('standard', 1), ('plus', 2), ('enterprise', 3) AS t(tier, rnk)
), downgrades AS (
  SELECT
    c.customer_id,
    min(c.__START_AT)                        AS downgrade_ts,
    min_by(c.tier, c.__START_AT)             AS downgraded_to
  FROM customer_versions c
  JOIN outage_orders o USING (customer_id)
  JOIN tier_rank new_t ON new_t.tier = c.tier
  JOIN tier_rank old_t ON old_t.tier = o.tier_at_outage
  CROSS JOIN params p
  WHERE c.__START_AT >= p.outage_end
    AND c.__START_AT <  p.outage_end + make_dt_interval(p.window_days)
    AND new_t.rnk < old_t.rnk
  GROUP BY c.customer_id
), current_customers AS (
  SELECT customer_id, name AS customer_name, tier AS current_tier
  FROM customer_versions
  WHERE __END_AT IS NULL
)
SELECT
  o.customer_id,
  cc.customer_name,
  o.region,
  o.country,
  o.tier_at_outage,
  cc.current_tier,
  o.gateways_used,
  o.outage_orders,
  o.failed_orders,
  o.failed_attempts,
  o.system_failed_attempts,
  o.failed_attempts > 0                        AS is_affected,
  o.lost_revenue,
  o.revenue_during_outage,
  coalesce(r.revenue_30d_before, 0)            AS revenue_30d_before,
  coalesce(r.revenue_after_window, 0)          AS revenue_after_window,
  o.worst_latency_ms,
  d.downgrade_ts IS NOT NULL                   AS downgraded_within_window,
  d.downgrade_ts,
  d.downgraded_to
FROM outage_orders o
LEFT JOIN revenue_around r     USING (customer_id)
LEFT JOIN downgrades d         USING (customer_id)
LEFT JOIN current_customers cc USING (customer_id);
