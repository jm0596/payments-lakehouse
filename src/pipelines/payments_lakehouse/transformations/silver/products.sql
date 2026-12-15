-- Silver: one current row per product (a re-sent catalog file must not duplicate products).
-- Reads use plain names resolved against the schema set by USE (a read through IDENTIFIER()
-- is not linked to the pipeline dataset); the target name stays parameterized.
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:bronze_schema);

CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER(:catalog || '.' || :silver_schema || '.products')
COMMENT 'Product catalog, one row per product_id (latest arrival wins)'
AS SELECT
  product_id,
  name     AS product_name,
  category,
  list_price
FROM products
WHERE product_id IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY product_id ORDER BY _ingested_at DESC, _source_file DESC) = 1;
