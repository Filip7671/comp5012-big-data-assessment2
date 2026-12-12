## Data Quality & Rejection Summary

### Pipeline Reconciliation
- **Source Dimensions:** 180 unique customers (`customers.csv`) and 36 unique products (`products.csv`).
- **Raw Order Lines (`raw_order_lines`):** 1,779 ingested rows reduced to **1,773** latest business-key records per `(order_id, line_no)` ordered by `ingest_ts` (6 superseded/duplicate rows removed).
- **Eligible Silver Lines (`silver_order_lines`):** **1,622** valid line items across **825** distinct orders, yielding **200,060.80** total net revenue in both BigQuery and PySpark batch runs.
- **Rejected Latest Records (`rejection_log`):** **151** non-eligible records from the latest deduplicated set (132 with non-`Completed` status such as `Cancelled`, and 19 `Completed` records failing numeric, timestamp, or foreign-key checks).

### Eligibility & Rejection Rules
A deduplicated order line is accepted into `silver_order_lines` only if all of the following conditions hold:
1. **Valid Business Key & Timestamps:** Non-empty `order_id`, positive integer `line_no`, and parseable `order_ts` and `ingest_ts` timestamps.
2. **Completed Order Status:** `status = 'Completed'`; non-completed records (such as `Cancelled`) are logged with reason `NON_COMPLETED_STATUS`.
3. **Valid Quantities, Prices & Discounts:** Positive integer `quantity` (`> 0`), non-negative `unit_price` (`>= 0`), and `discount_pct` within `[0, 1]`. Invalid values are logged under `INVALID_QUANTITY`, `INVALID_UNIT_PRICE`, or `INVALID_DISCOUNT`.
4. **Referential Integrity:** `customer_id` exists in `customers` (`UNKNOWN_CUSTOMER_ID`) and `product_id` exists in `products` (`UNKNOWN_PRODUCT_ID`).

### Streaming Data Quality & Spark 4 ANSI Handling
- Event batches (`events_batch_001.json` and `events_batch_002.json`) are ingested as strings with an explicit schema.
- Under Spark 4 ANSI mode, `to_timestamp()` raises `CAST_INVALID_INPUT` on malformed strings such as `'not-a-time'`. Replacing this with `try_to_timestamp()` safely converts malformed timestamps to `NULL` so invalid records are filtered out without crashing the streaming query.
- Valid events are restricted to known regions (`North`, `South`, `East`, `West`), deduplicated on `event_id` with a `1 day` watermark, and persisted incrementally via a durable checkpoint (`availableNow=True`).