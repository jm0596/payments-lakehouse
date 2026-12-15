-- Gold: hourly health per gateway, from payment attempts (refunds excluded).
-- Reads use plain names resolved against the schema set by USE (a read through IDENTIFIER()
-- is not linked to the pipeline dataset); the target name stays parameterized.
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:silver_schema);

CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER(:catalog || '.' || :gold_schema || '.gateway_health_hourly')
CLUSTER BY (hour_ts)
COMMENT 'Hourly payment attempts, failure rate, retries and latency per gateway'
AS SELECT
  date_trunc('HOUR', payment_ts)                                  AS hour_ts,
  to_date(payment_ts)                                             AS payment_date,
  gateway,
  count(*)                                                        AS attempts,
  count_if(status_clean = 'succeeded')                            AS succeeded_attempts,
  count_if(status_clean = 'failed')                               AS failed_attempts,
  count_if(status_clean = 'unknown')                              AS unknown_status_attempts,
  count_if(failure_category = 'system')                           AS system_failures,
  count_if(attempt_number > 1)                                    AS retry_attempts,
  round(100.0 * count_if(status_clean = 'failed')
        / nullif(count_if(status_clean IN ('succeeded', 'failed')), 0), 2) AS failure_rate_pct,
  round(100.0 * count_if(attempt_number > 1) / count(*), 2)      AS retry_rate_pct,
  percentile_approx(latency_ms, 0.5)                              AS p50_latency_ms,
  percentile_approx(latency_ms, 0.95)                             AS p95_latency_ms,
  round(avg(latency_ms))                                          AS avg_latency_ms
FROM payments
WHERE status_clean <> 'refunded'
GROUP BY ALL;
