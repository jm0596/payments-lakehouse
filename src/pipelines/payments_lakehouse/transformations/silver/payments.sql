-- Silver: typed payment attempts and refunds.
-- Rows without keys or a timestamp are dropped; unknown statuses are kept (warn)
-- and normalised to 'unknown' so gold can report them instead of guessing.
-- The streaming read below resolves against the bronze schema (STREAM() does not take IDENTIFIER())
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:bronze_schema);

CREATE OR REFRESH STREAMING TABLE IDENTIFIER(:catalog || '.' || :silver_schema || '.payments') (
  CONSTRAINT has_payment_keys  EXPECT (payment_id IS NOT NULL AND order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT has_payment_ts    EXPECT (payment_ts IS NOT NULL)                          ON VIOLATION DROP ROW,
  CONSTRAINT known_status      EXPECT (status IN ('succeeded', 'failed', 'refunded')),
  CONSTRAINT has_gateway       EXPECT (gateway IS NOT NULL),
  CONSTRAINT valid_attempt     EXPECT (attempt_number BETWEEN 1 AND 10),
  CONSTRAINT valid_latency     EXPECT (latency_ms >= 0)
)
COMMENT 'Payment attempts and refunds; status_clean maps unexpected statuses to unknown'
AS SELECT
  payment_id,
  order_id,
  gateway,
  attempt_number,
  status,
  CASE WHEN lower(status) IN ('succeeded', 'failed', 'refunded') THEN lower(status) ELSE 'unknown' END AS status_clean,
  failure_code,
  CASE
    WHEN failure_code IN ('GATEWAY_TIMEOUT', 'PROCESSOR_UNAVAILABLE') THEN 'system'
    WHEN failure_code IS NOT NULL THEN 'card'
  END AS failure_category,
  latency_ms,
  amount,
  upper(currency) AS currency,
  payment_ts,
  _source_file,
  _ingested_at
FROM STREAM(payments);
