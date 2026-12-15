-- Bronze: product catalog files, ingested incrementally with file lineage.
CREATE OR REFRESH STREAMING TABLE IDENTIFIER(:catalog || '.' || :bronze_schema || '.products')
COMMENT 'Raw product catalog rows from the landing volume, with source file and arrival time'
AS SELECT
  *,
  _metadata.file_path              AS _source_file,
  _metadata.file_modification_time AS _file_modified_at,
  current_timestamp()              AS _ingested_at
FROM STREAM read_files(
  :landing_path || '/products',
  format => 'json',
  schemaHints => 'product_id STRING, name STRING, category STRING, list_price DECIMAL(10,2)'
);
