-- Bronze: customer change feed (INSERT / UPDATE / DELETE events).
CREATE OR REFRESH STREAMING TABLE IDENTIFIER(:catalog || '.' || :bronze_schema || '.customers')
COMMENT 'Raw customer change events from the landing volume, with source file and arrival time'
AS SELECT
  *,
  _metadata.file_path              AS _source_file,
  _metadata.file_modification_time AS _file_modified_at,
  current_timestamp()              AS _ingested_at
FROM STREAM read_files(
  :landing_path || '/customers',
  format => 'json',
  schemaHints => 'customer_id STRING, name STRING, email STRING, region STRING, country STRING, tier STRING, operation STRING, sequence_num BIGINT, event_ts TIMESTAMP'
);
