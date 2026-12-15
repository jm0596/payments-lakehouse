-- Bronze: order line items (CSV). Bad rows and duplicates are kept here on purpose;
-- silver enforces quality.
CREATE OR REFRESH STREAMING TABLE IDENTIFIER(:catalog || '.' || :bronze_schema || '.orders')
COMMENT 'Raw order line items from the landing volume, with source file and arrival time'
AS SELECT
  *,
  _metadata.file_path              AS _source_file,
  _metadata.file_modification_time AS _file_modified_at,
  current_timestamp()              AS _ingested_at
FROM STREAM read_files(
  :landing_path || '/orders',
  format => 'csv',
  header => true,
  schemaHints => 'order_id STRING, line_no INT, customer_id STRING, product_id STRING, quantity INT, unit_price DECIMAL(12,2), amount DECIMAL(12,2), currency STRING, channel STRING, order_ts TIMESTAMP'
);
