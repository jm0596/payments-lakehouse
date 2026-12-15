-- Silver: clean, typed, de-duplicated order lines.
-- Invalid lines are dropped by expectations; re-sent orders are collapsed by
-- (order_id, line_no) with an Auto CDC SCD Type 1 upsert.

-- Streaming reads below resolve against the bronze schema (STREAM() does not take IDENTIFIER())
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:bronze_schema);

CREATE TEMPORARY VIEW orders_clean (
  CONSTRAINT has_order_keys    EXPECT (order_id IS NOT NULL AND line_no IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT has_customer      EXPECT (customer_id IS NOT NULL)                      ON VIOLATION DROP ROW,
  CONSTRAINT positive_amount   EXPECT (amount > 0)                                   ON VIOLATION DROP ROW,
  CONSTRAINT not_future_dated  EXPECT (order_ts <= current_timestamp())              ON VIOLATION DROP ROW,
  CONSTRAINT has_product       EXPECT (product_id IS NOT NULL),
  CONSTRAINT amount_matches_qty_x_price EXPECT (abs(amount - quantity * unit_price) < 0.01)
)
COMMENT 'Order lines that pass the bronze to silver quality rules'
AS SELECT
  order_id,
  line_no,
  customer_id,
  product_id,
  quantity,
  unit_price,
  amount,
  upper(currency) AS currency,
  lower(channel)  AS channel,
  order_ts,
  _source_file,
  _ingested_at
FROM STREAM(orders);

-- Targets below resolve against the silver schema (AUTO CDC INTO does not take IDENTIFIER())
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:silver_schema);

CREATE OR REFRESH STREAMING TABLE orders
COMMENT 'Order line items: valid and de-duplicated on (order_id, line_no)';

CREATE FLOW orders_dedup
AS AUTO CDC INTO orders
FROM STREAM(orders_clean)
KEYS (order_id, line_no)
SEQUENCE BY STRUCT(_ingested_at, _source_file)
STORED AS SCD TYPE 1;
