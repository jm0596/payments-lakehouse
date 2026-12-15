-- Governed metric view on the gold order fact.
-- Run by the bundle job `payments_lakehouse_semantic_layer` with :catalog and :gold_schema.
-- `source: fact_orders` resolves against the catalog/schema set below and is stored with the view.
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:gold_schema);

CREATE OR REPLACE VIEW payment_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: fact_orders
comment: >-
  Payments Lakehouse KPIs on gold.fact_orders (one row per order). Tier, region and
  country are the customer's values at order time. Gateway is the gateway of the
  order's first payment attempt.

dimensions:
  - name: Order Date
    expr: order_date
    comment: Calendar date of the order (UTC)
    synonyms: [date, day]
  - name: Order Hour
    expr: order_hour
    comment: Order timestamp truncated to the hour (UTC)
    synonyms: [hour, hourly]
  - name: Hour of Day
    expr: hour(order_ts)
    comment: Hour of day 0-23 (UTC)
  - name: Region
    expr: region
    comment: Customer region at order time (NA, EU, APAC, LATAM)
  - name: Country
    expr: country
  - name: Channel
    expr: channel
    comment: web, mobile_app or sales_rep
  - name: Gateway
    expr: gateway
    comment: Payment gateway of the order's first attempt
    synonyms: [payment gateway, processor, PSP]
  - name: Tier
    expr: tier_at_order
    comment: Customer tier at order time (standard, plus, enterprise)
    synonyms: [customer tier, segment]
  - name: Payment Status
    expr: payment_status
    comment: Outcome of the order's last payment attempt - paid, failed, unknown or no_payment

measures:
  - name: Revenue
    expr: SUM(revenue)
    comment: Amount of orders whose last payment attempt succeeded
    synonyms: [sales, paid revenue]
    format:
      type: currency
      currency_code: USD
      abbreviation: compact
  - name: Lost Revenue
    expr: SUM(lost_revenue)
    comment: Amount of orders whose last payment attempt failed
    synonyms: [failed revenue, revenue lost]
    format:
      type: currency
      currency_code: USD
      abbreviation: compact
  - name: Gateway Error Lost Revenue
    expr: SUM(lost_revenue) FILTER (WHERE system_failed_attempts > 0)
    comment: >-
      Lost revenue on orders that hit a gateway/system error (GATEWAY_TIMEOUT or
      PROCESSOR_UNAVAILABLE) - the outage cost, excluding ordinary card declines
    synonyms: [outage lost revenue, outage cost]
    format:
      type: currency
      currency_code: USD
      abbreviation: compact
  - name: Orders
    expr: COUNT(1)
    format:
      type: number
      abbreviation: compact
  - name: Failed Orders
    expr: COUNT(1) FILTER (WHERE is_failed)
    comment: Orders whose last payment attempt failed
    format:
      type: number
  - name: Payment Attempts
    expr: SUM(payment_attempts)
    comment: Payment attempts including retries (refunds excluded)
    format:
      type: number
      abbreviation: compact
  - name: Failed Payment Attempts
    expr: SUM(failed_attempts)
    format:
      type: number
  - name: Payment Failure Rate
    expr: MEASURE(`Failed Payment Attempts`) / MEASURE(`Payment Attempts`)
    comment: Share of payment attempts that failed
    synonyms: [failure rate, decline rate]
    format:
      type: percentage
      decimal_places:
        type: max
        places: 1
  - name: Order Failure Rate
    expr: MEASURE(`Failed Orders`) / MEASURE(`Orders`)
    comment: Share of orders lost to a failed payment
    format:
      type: percentage
      decimal_places:
        type: max
        places: 1
  - name: Affected Enterprise Customers
    expr: COUNT(DISTINCT customer_id) FILTER (WHERE tier_at_order = 'enterprise' AND system_failed_attempts > 0)
    comment: >-
      Distinct customers who were enterprise at order time and had at least one payment
      attempt fail with a system error (GATEWAY_TIMEOUT or PROCESSOR_UNAVAILABLE)
    synonyms: [impacted enterprise customers]
    format:
      type: number
  - name: Customers
    expr: COUNT(DISTINCT customer_id)
    format:
      type: number
  - name: Refunded Amount
    expr: SUM(refunded_amount)
    format:
      type: currency
      currency_code: USD
      abbreviation: compact
$$;
