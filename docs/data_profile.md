# Raw data profile: Payments Lakehouse

Profiled on 2026-12-15 from the landing files in `/Volumes/payments/payments_lake/raw_data/`, read directly with `read_files`. Covers the 60 days of history (1 Oct – 29 Nov 2026). All times are UTC.

## Summary

- All four sources are present and readable, and none has rows that failed to parse (`_rescued_data` is empty).
- The atlas_pay outage on **12 Nov, 09:00–14:00** shows clearly in the raw payments: about 58% of attempts fail with a median latency above 4 s, against about 2% and 320 ms normally. Both other gateways stay normal.
- Every deliberate quality problem is present at the planned rate, and every one can be caught with a simple rule (table below).
- Two type issues for the pipeline: `payment_ts` and `event_ts` are read as strings, and `customers.sequence_num` is unique only within a customer.

## Volumes

| Source | Format | Files | Rows | Keys | Time range |
|---|---|---|---|---|---|
| products | JSON | 1 | 40 | 40 `product_id` | — |
| customers | JSON change feed | 4 | 23,147 | 20,000 `customer_id` | 2022-08-23 → 2026-11-29 |
| orders | CSV with header | 12 | 436,357 lines | 268,817 `order_id`, 19,945 customers | 2026-10-01 → 2026-11-29, plus 259 future-dated orders up to 2027-10-15 |
| payments | JSON | 12 | 275,913 | 275,913 `payment_id`, 268,816 orders | 2026-10-01 → 2026-11-29 |

**Inferred types.** Orders columns get proper numeric and timestamp types. In payments, `payment_ts` comes through as a **string**, as does `event_ts` in customers, so the pipeline must cast them. `attempt_number` and `latency_ms` come through as bigint, and `amount` as double.

## Data quality findings

| # | Problem | Source | Count | Rule to catch it (Step 3) |
|---|---|---|---|---|
| 1 | Missing `customer_id` | orders | 2,242 lines (1,379 orders) | `customer_id IS NOT NULL`, drop |
| 2 | Amount of zero or less | orders | 1,284 lines, min −$9,895.50 | `amount > 0`, drop |
| 3 | Future `order_ts` | orders | 443 lines (259 orders), latest 2027-10-15 | `order_ts <= current_timestamp()`, drop |
| 4 | Duplicated orders | orders | 4,567 extra lines. A whole order is re-sent, and the copy always lands in a different file. | De-duplicate on (`order_id`, `line_no`) in silver |
| 5 | Unknown payment status | payments | 819: `PENDING_REVIEW` 279, `UNKNWN` 270, null 270 | `status IN ('succeeded','failed','refunded')`, warn or drop |
| 6 | Deleted customers | customers | 65 `DELETE` events with only the key filled in | Handled by SCD2 `APPLY AS DELETE`, not an error |

Referential integrity holds otherwise:
- **Orders → customers:** every non-null `customer_id` has an `INSERT`.
- **Payments → orders:** every payment has a matching order.
- **Orders → payments:** one order has no payment, `O261129230043`, placed at 23:59:57 on 29 Nov. Its payment falls on 30 Nov and arrives with the extra day in Step 4.

## Distributions

**Customers** (from the 20,000 `INSERT` events)
- **Tier:** standard 72.0%, plus 19.9%, enterprise 8.2%.
- **Region:** NA 45.3% (US, CA), EU 29.9% (6 countries), APAC 17.9% (4), LATAM 6.9% (4).
- **Change feed:**
  - 3,082 `UPDATE` events, which are email changes, address moves and tier downgrades.
  - 77 `INSERT` events fall inside the window.
  - 16,881 customers have 1 event, 3,091 have 2, and 28 have 3.
- **Sequence numbers:** `sequence_num` repeats across different customers but never within one, so it can order SCD2 changes per customer.

**Orders**
- **Size:** 1.6 lines per order on average. Line amount median $129.60, 99th percentile $4,998.
- **Channel:** web 54.3% of orders ($99.3M), mobile_app 36.7% ($56.7M), sales_rep 9.0% ($54.3M). sales_rep is almost entirely enterprise, so it brings in a quarter of the revenue from a tenth of the orders.
- **Concentration:** the top 10% of customers bring in 60.8% of revenue.
- **Tier revenue:** enterprise 47.4%, standard 30.2%, plus 22.4%.
- **Products:** P001 Wireless Earbuds is the most popular, with 56K lines and $7.8M. There are 40 products in 5 categories, priced from $14.50 to $2,499.
- **Hour of day:** busiest at 11–13h (about 300 orders per hour) and 19–20h (about 310), quietest at 03–04h (about 28).
- **Day of week:** Friday averages 5,158 orders a day and Sunday 3,876.
- **Daily range:** 3,516 orders on 4 Oct (a Sunday) up to 8,172 on 27 Nov (Black Friday). The daily average is 4,476.

**Payments**
- **Status:** succeeded 95.9%, failed 2.5%, refunded 1.3%, unknown 0.3%.
- **Gateway share (first attempts):** atlas_pay 70%, beacon_pay 20%, cobalt_pay 10%.
- **Retries:** 2,322 second attempts and 186 third attempts on atlas_pay.
- **Latency:** median 349 ms, 99th percentile 976 ms, maximum 19.4 s.
- **Failure codes:**
  - Card failures (CARD_DECLINED, INSUFFICIENT_FUNDS, DO_NOT_HONOR) happen all the time.
  - System failures (GATEWAY_TIMEOUT, PROCESSOR_UNAVAILABLE) happen almost only in the outage: 872 of 908.

## The outage in the raw data

atlas_pay on Thursday 12 Nov, by hour:

| Hour (UTC) | Attempts | Failure % | p50 latency |
|---|---|---|---|
| 07:00 | 123 | 0.8 | 320 ms |
| 08:00 | 142 | 5.6 (degrading from 08:45) | 360 ms |
| **09:00** | 252 | **59.9** | **4,277 ms** |
| **10:00** | 286 | **54.5** | **4,505 ms** |
| **11:00** | 362 | **57.5** | **4,131 ms** |
| **12:00** | 316 | **58.2** | **4,838 ms** |
| **13:00** | 336 | **61.0** | **4,139 ms** |
| 14:00 | 235 | 13.6 (recovering until 14:45) | 1,099 ms |
| 15:00 | 170 | 0.6 | 323 ms |

During those hours, beacon_pay failed 1.3% of attempts and cobalt_pay 2.0%, which is normal for both.

From the Step 1 checks:
- **Lost revenue:** 375 atlas_pay orders failed in the window, worth **$322,945**.
- **Downgrades:** 43.2% of affected enterprise customers downgraded within 14 days, against 1.1% of other enterprise customers.

## Notes for the pipeline (Step 3)

1. Cast `payment_ts` and `event_ts` to timestamps in bronze or silver.
2. Read orders as CSV with a header. Duplicates come in different files, so de-duplication has to happen in silver, not per file.
3. Use `customer_id` as the SCD2 key, `sequence_num` to order changes, and `operation = 'DELETE'` to mark deletes.
4. The order outcome is the status of the order's **last** attempt. Refunds are separate rows with `status = 'refunded'` and should not count as attempts.
5. Data lost between bronze and silver orders is about 1.6% of lines: problems 1–3 add up to about 0.9%, and de-duplication about 1%. Base the guard threshold on this.
