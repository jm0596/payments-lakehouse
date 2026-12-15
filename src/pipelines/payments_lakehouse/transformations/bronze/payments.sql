-- Bronze: payment attempts and refunds.
CREATE OR REFRESH STREAMING TABLE IDENTIFIER(:catalog || '.' || :bronze_schema || '.payments')
COMMENT 'Raw payment attempts and refunds from the landing volume, with source file and arrival time'
AS SELECT
  *,
  _metadata.file_path              AS _source_file,
  _metadata.file_modification_time AS _file_modified_at,
  current_timestamp()              AS _ingested_at
FROM STREAM read_files(
  :landing_path || '/payments',
  format => 'json',
  schemaHints => 'payment_id STRING, order_id STRING, gateway STRING, attempt_number INT, status STRING, failure_code STRING, latency_ms INT, amount DECIMAL(12,2), currency STRING, payment_ts TIMESTAMP'
);
