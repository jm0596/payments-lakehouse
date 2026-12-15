-- Silver: customer history as SCD Type 2.
-- Quality rules run on the change feed before it is applied.

-- Streaming reads below resolve against the bronze schema (STREAM() does not take IDENTIFIER())
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:bronze_schema);

CREATE TEMPORARY VIEW customers_changes_clean (
  CONSTRAINT has_customer_id  EXPECT (customer_id IS NOT NULL)                    ON VIOLATION DROP ROW,
  CONSTRAINT valid_operation  EXPECT (operation IN ('INSERT', 'UPDATE', 'DELETE')) ON VIOLATION DROP ROW,
  CONSTRAINT has_event_ts     EXPECT (event_ts IS NOT NULL)                       ON VIOLATION DROP ROW,
  CONSTRAINT valid_tier       EXPECT (operation = 'DELETE' OR tier IN ('standard', 'plus', 'enterprise')),
  CONSTRAINT valid_region     EXPECT (operation = 'DELETE' OR region IN ('NA', 'EU', 'APAC', 'LATAM'))
)
COMMENT 'Customer change events, typed and validated'
AS SELECT
  customer_id,
  name,
  lower(email) AS email,
  region,
  country,
  lower(tier)  AS tier,
  upper(operation) AS operation,
  sequence_num,
  event_ts
FROM STREAM(customers);

-- Targets below resolve against the silver schema (AUTO CDC INTO does not take IDENTIFIER())
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:silver_schema);

CREATE OR REFRESH STREAMING TABLE customers
COMMENT 'Customer dimension, SCD Type 2: one row per version, valid from __START_AT until __END_AT (NULL = current)';

CREATE FLOW customers_scd2
AS AUTO CDC INTO customers
FROM STREAM(customers_changes_clean)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
-- event_ts is unique per customer (checked in the Step 2 profile) and keeps
-- __START_AT / __END_AT as timestamps for as-of joins
SEQUENCE BY event_ts
COLUMNS * EXCEPT (operation, sequence_num, event_ts)
STORED AS SCD TYPE 2;
