-- ============================================================================
-- COMP 5012 Big Data - Assessment 2: BigQuery End-to-End Analytics Pipeline
-- Project: comp5012-assessment2-517514
-- Dataset: retail_capstone
-- ============================================================================

-- ----------------------------------------------------------------------------
-- STEP 1: SOURCE PROFILING & ROW COUNT VERIFICATION
-- ----------------------------------------------------------------------------
SELECT
  'raw_customers' AS table_name,
  COUNT(*) AS total_rows,
  COUNT(DISTINCT customer_id) AS distinct_ids
FROM `comp5012-assessment2-517514.retail_capstone.raw_customers`

UNION ALL

SELECT
  'raw_products' AS table_name,
  COUNT(*) AS total_rows,
  COUNT(DISTINCT product_id) AS distinct_ids
FROM `comp5012-assessment2-517514.retail_capstone.raw_products`

UNION ALL

SELECT
  'raw_order_lines' AS table_name,
  COUNT(*) AS total_rows,
  COUNT(DISTINCT CONCAT(CAST(order_id AS STRING), '-', CAST(line_no AS STRING))) AS distinct_ids
FROM `comp5012-assessment2-517514.retail_capstone.raw_order_lines`;

-- ----------------------------------------------------------------------------
-- STEP 2: SILVER LAYER (DEDUPLICATED & VALIDATED ELIGIBLE SALES)
-- Business key: (order_id, line_no), keeping latest valid ingest_ts with
-- deterministic tie-breakers across raw string attributes.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TABLE `comp5012-assessment2-517514.retail_capstone.silver_order_lines` AS
WITH deduped AS (
  SELECT
    TRIM(CAST(order_id AS STRING)) AS order_id,
    SAFE_CAST(TRIM(CAST(line_no AS STRING)) AS INT64) AS line_no,
    TRIM(CAST(order_ts AS STRING)) AS order_ts_raw,
    SAFE_CAST(TRIM(CAST(order_ts AS STRING)) AS TIMESTAMP) AS order_ts,
    TRIM(CAST(customer_id AS STRING)) AS customer_id,
    TRIM(CAST(product_id AS STRING)) AS product_id,
    TRIM(CAST(quantity AS STRING)) AS quantity_raw,
    SAFE_CAST(TRIM(CAST(quantity AS STRING)) AS INT64) AS quantity,
    TRIM(CAST(unit_price AS STRING)) AS unit_price_raw,
    SAFE_CAST(TRIM(CAST(unit_price AS STRING)) AS NUMERIC) AS unit_price,
    TRIM(CAST(discount_pct AS STRING)) AS discount_pct_raw,
    SAFE_CAST(TRIM(CAST(discount_pct AS STRING)) AS NUMERIC) AS discount_pct,
    TRIM(CAST(status AS STRING)) AS status,
    TRIM(CAST(ingest_ts AS STRING)) AS ingest_ts_raw,
    SAFE_CAST(TRIM(CAST(ingest_ts AS STRING)) AS TIMESTAMP) AS ingest_ts
  FROM `comp5012-assessment2-517514.retail_capstone.raw_order_lines`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(CAST(order_id AS STRING)), SAFE_CAST(TRIM(CAST(line_no AS STRING)) AS INT64)
    ORDER BY
      SAFE_CAST(TRIM(CAST(ingest_ts AS STRING)) AS TIMESTAMP) DESC,
      TRIM(CAST(ingest_ts AS STRING)) DESC,
      TRIM(CAST(order_ts AS STRING)) DESC,
      TRIM(CAST(customer_id AS STRING)) DESC,
      TRIM(CAST(product_id AS STRING)) DESC,
      TRIM(CAST(quantity AS STRING)) DESC,
      TRIM(CAST(unit_price AS STRING)) DESC,
      TRIM(CAST(discount_pct AS STRING)) DESC,
      TRIM(CAST(status AS STRING)) DESC
  ) = 1
),
validated AS (
  SELECT
    d.*,
    c.customer_id IS NOT NULL AS valid_customer,
    p.product_id IS NOT NULL AS valid_product,
    c.region AS customer_region,
    c.channel AS customer_channel,
    p.category AS product_category,
    p.product_name,
    (
      d.order_id IS NOT NULL AND d.order_id != ''
      AND d.line_no IS NOT NULL AND d.line_no > 0
      AND d.order_ts IS NOT NULL
      AND d.ingest_ts IS NOT NULL
      AND d.status = 'Completed'
      AND d.quantity IS NOT NULL AND d.quantity > 0
      AND d.unit_price IS NOT NULL AND d.unit_price >= 0
      AND d.discount_pct IS NOT NULL AND d.discount_pct BETWEEN 0 AND 1
      AND c.customer_id IS NOT NULL
      AND p.product_id IS NOT NULL
    ) AS is_eligible
  FROM deduped AS d
  LEFT JOIN `comp5012-assessment2-517514.retail_capstone.raw_customers` AS c
    ON d.customer_id = TRIM(CAST(c.customer_id AS STRING))
  LEFT JOIN `comp5012-assessment2-517514.retail_capstone.raw_products` AS p
    ON d.product_id = TRIM(CAST(p.product_id AS STRING))
)
SELECT
  order_id,
  line_no,
  order_ts,
  customer_id,
  customer_region,
  customer_channel,
  product_id,
  product_category,
  product_name,
  quantity,
  unit_price,
  discount_pct,
  status,
  ingest_ts,
  CAST(quantity AS NUMERIC) * unit_price * (1 - discount_pct) AS revenue
FROM validated
WHERE is_eligible;

-- ----------------------------------------------------------------------------
-- STEP 3: QUALITY LEDGER & REJECTION LOG
-- Captures non-eligible latest business-key rows with primary reason codes.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TABLE `comp5012-assessment2-517514.retail_capstone.rejection_log` AS
WITH deduped AS (
  SELECT
    TRIM(CAST(order_id AS STRING)) AS order_id,
    SAFE_CAST(TRIM(CAST(line_no AS STRING)) AS INT64) AS line_no,
    TRIM(CAST(order_ts AS STRING)) AS order_ts_raw,
    SAFE_CAST(TRIM(CAST(order_ts AS STRING)) AS TIMESTAMP) AS order_ts,
    TRIM(CAST(customer_id AS STRING)) AS customer_id,
    TRIM(CAST(product_id AS STRING)) AS product_id,
    TRIM(CAST(quantity AS STRING)) AS quantity_raw,
    SAFE_CAST(TRIM(CAST(quantity AS STRING)) AS INT64) AS quantity,
    TRIM(CAST(unit_price AS STRING)) AS unit_price_raw,
    SAFE_CAST(TRIM(CAST(unit_price AS STRING)) AS NUMERIC) AS unit_price,
    TRIM(CAST(discount_pct AS STRING)) AS discount_pct_raw,
    SAFE_CAST(TRIM(CAST(discount_pct AS STRING)) AS NUMERIC) AS discount_pct,
    TRIM(CAST(status AS STRING)) AS status,
    TRIM(CAST(ingest_ts AS STRING)) AS ingest_ts_raw,
    SAFE_CAST(TRIM(CAST(ingest_ts AS STRING)) AS TIMESTAMP) AS ingest_ts
  FROM `comp5012-assessment2-517514.retail_capstone.raw_order_lines`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(CAST(order_id AS STRING)), SAFE_CAST(TRIM(CAST(line_no AS STRING)) AS INT64)
    ORDER BY
      SAFE_CAST(TRIM(CAST(ingest_ts AS STRING)) AS TIMESTAMP) DESC,
      TRIM(CAST(ingest_ts AS STRING)) DESC,
      TRIM(CAST(order_ts AS STRING)) DESC,
      TRIM(CAST(customer_id AS STRING)) DESC,
      TRIM(CAST(product_id AS STRING)) DESC,
      TRIM(CAST(quantity AS STRING)) DESC,
      TRIM(CAST(unit_price AS STRING)) DESC,
      TRIM(CAST(discount_pct AS STRING)) DESC,
      TRIM(CAST(status AS STRING)) DESC
  ) = 1
),
checked AS (
  SELECT
    d.*,
    CASE
      WHEN d.order_ts IS NULL THEN 'INVALID_ORDER_TS'
      WHEN d.ingest_ts IS NULL THEN 'INVALID_INGEST_TS'
      WHEN d.quantity IS NULL OR d.quantity <= 0 THEN 'INVALID_QUANTITY'
      WHEN d.unit_price IS NULL OR d.unit_price < 0 THEN 'INVALID_UNIT_PRICE'
      WHEN d.discount_pct IS NULL OR d.discount_pct NOT BETWEEN 0 AND 1 THEN 'INVALID_DISCOUNT'
      WHEN c.customer_id IS NULL THEN 'UNKNOWN_CUSTOMER_ID'
      WHEN p.product_id IS NULL THEN 'UNKNOWN_PRODUCT_ID'
      WHEN d.status != 'Completed' THEN 'NON_COMPLETED_STATUS'
      ELSE 'OTHER'
    END AS primary_rejection_reason,
    (
      d.order_id IS NOT NULL AND d.order_id != ''
      AND d.line_no IS NOT NULL AND d.line_no > 0
      AND d.order_ts IS NOT NULL
      AND d.ingest_ts IS NOT NULL
      AND d.status = 'Completed'
      AND d.quantity IS NOT NULL AND d.quantity > 0
      AND d.unit_price IS NOT NULL AND d.unit_price >= 0
      AND d.discount_pct IS NOT NULL AND d.discount_pct BETWEEN 0 AND 1
      AND c.customer_id IS NOT NULL
      AND p.product_id IS NOT NULL
    ) AS is_eligible
  FROM deduped AS d
  LEFT JOIN `comp5012-assessment2-517514.retail_capstone.raw_customers` AS c
    ON d.customer_id = TRIM(CAST(c.customer_id AS STRING))
  LEFT JOIN `comp5012-assessment2-517514.retail_capstone.raw_products` AS p
    ON d.product_id = TRIM(CAST(p.product_id AS STRING))
)
SELECT
  order_id,
  line_no,
  order_ts_raw,
  customer_id,
  product_id,
  quantity_raw,
  unit_price_raw,
  discount_pct_raw,
  status,
  ingest_ts_raw,
  primary_rejection_reason
FROM checked
WHERE NOT is_eligible;

-- Reconciliation check across raw, silver, and rejection tables
SELECT
  (SELECT COUNT(*) FROM `comp5012-assessment2-517514.retail_capstone.raw_order_lines`) AS raw_rows,
  (SELECT COUNT(*) FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`) AS eligible_silver_rows,
  (SELECT COUNT(DISTINCT order_id) FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`) AS distinct_eligible_orders,
  (SELECT COUNT(*) FROM `comp5012-assessment2-517514.retail_capstone.rejection_log`) AS rejected_latest_rows,
  (SELECT ROUND(SUM(revenue), 2) FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`) AS total_eligible_revenue;

-- ----------------------------------------------------------------------------
-- STEP 4: GOLD LAYER TABLES
-- ----------------------------------------------------------------------------

-- Gold Table 1: Monthly Sales Summary (2025)
CREATE OR REPLACE TABLE `comp5012-assessment2-517514.retail_capstone.gold_monthly_sales` AS
SELECT
  FORMAT_TIMESTAMP('%Y-%m', order_ts) AS order_month,
  COUNT(*) AS eligible_lines,
  COUNT(DISTINCT order_id) AS distinct_orders,
  COUNT(DISTINCT customer_id) AS active_customers,
  SUM(quantity) AS total_units,
  ROUND(SUM(revenue), 2) AS total_revenue,
  ROUND(SUM(revenue) / COUNT(DISTINCT order_id), 2) AS avg_order_value
FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`
GROUP BY order_month
ORDER BY order_month;

-- Gold Table 2: Category Sales Summary
CREATE OR REPLACE TABLE `comp5012-assessment2-517514.retail_capstone.gold_category_sales` AS
SELECT
  product_category,
  COUNT(*) AS eligible_lines,
  COUNT(DISTINCT order_id) AS distinct_orders,
  SUM(quantity) AS total_units,
  ROUND(SUM(CAST(quantity AS NUMERIC) * unit_price), 2) AS gross_revenue,
  ROUND(SUM(revenue), 2) AS net_revenue,
  ROUND(AVG(discount_pct) * 100, 2) AS avg_discount_pct
FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`
GROUP BY product_category
ORDER BY net_revenue DESC;

-- Gold Table 3: Regional & Channel Sales Summary
CREATE OR REPLACE TABLE `comp5012-assessment2-517514.retail_capstone.gold_region_sales` AS
SELECT
  customer_region,
  customer_channel,
  COUNT(*) AS eligible_lines,
  COUNT(DISTINCT order_id) AS distinct_orders,
  COUNT(DISTINCT customer_id) AS active_customers,
  ROUND(SUM(revenue), 2) AS net_revenue
FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`
GROUP BY customer_region, customer_channel
ORDER BY customer_region, net_revenue DESC;

-- ----------------------------------------------------------------------------
-- STEP 5: ANALYTICAL QUERIES (7+ QUERIES INCLUDING WINDOWS & ARRAY_AGG/UNNEST)
-- ----------------------------------------------------------------------------

-- Query 1 (Q1): Monthly revenue, order volume, and AOV over 2025
SELECT *
FROM `comp5012-assessment2-517514.retail_capstone.gold_monthly_sales`
ORDER BY order_month;

-- Query 2 (Q2): Product category performance and revenue share
SELECT
  product_category,
  eligible_lines,
  distinct_orders,
  total_units,
  gross_revenue,
  net_revenue,
  avg_discount_pct,
  ROUND(net_revenue * 100.0 / SUM(net_revenue) OVER (), 2) AS revenue_share_pct
FROM `comp5012-assessment2-517514.retail_capstone.gold_category_sales`
ORDER BY net_revenue DESC;

-- Query 3 (Q3): Regional performance across customer acquisition channels
SELECT
  customer_region,
  SUM(eligible_lines) AS eligible_lines,
  SUM(distinct_orders) AS distinct_orders,
  SUM(active_customers) AS active_customers,
  ROUND(SUM(net_revenue), 2) AS total_regional_revenue,
  ROUND(SUM(net_revenue) / SUM(distinct_orders), 2) AS regional_aov
FROM `comp5012-assessment2-517514.retail_capstone.gold_region_sales`
GROUP BY customer_region
ORDER BY total_regional_revenue DESC;

-- Query 4 (Q4, Window Function 1): Top 3 customers by spend within each region
WITH customer_region_spend AS (
  SELECT
    customer_region,
    customer_id,
    COUNT(DISTINCT order_id) AS distinct_orders,
    COUNT(*) AS eligible_lines,
    ROUND(SUM(revenue), 2) AS total_spend
  FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`
  GROUP BY customer_region, customer_id
)
SELECT
  customer_region,
  customer_id,
  distinct_orders,
  eligible_lines,
  total_spend,
  DENSE_RANK() OVER (
    PARTITION BY customer_region
    ORDER BY total_spend DESC, customer_id ASC
  ) AS region_spend_rank
FROM customer_region_spend
QUALIFY region_spend_rank <= 3
ORDER BY customer_region, region_spend_rank, customer_id;

-- Query 5 (Q1, Window Function 2): Cumulative monthly revenue and MoM growth
SELECT
  order_month,
  distinct_orders,
  total_revenue,
  ROUND(SUM(total_revenue) OVER (
    ORDER BY order_month
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ), 2) AS cumulative_revenue,
  LAG(total_revenue) OVER (ORDER BY order_month) AS prev_month_revenue,
  ROUND(
    (total_revenue - LAG(total_revenue) OVER (ORDER BY order_month))
    / NULLIF(LAG(total_revenue) OVER (ORDER BY order_month), 0) * 100,
    2
  ) AS mom_growth_pct
FROM `comp5012-assessment2-517514.retail_capstone.gold_monthly_sales`
ORDER BY order_month;

-- Query 6 (Q5, Nested ARRAY_AGG): Order-level nested basket structure
CREATE OR REPLACE VIEW `comp5012-assessment2-517514.retail_capstone.v_orders_nested` AS
SELECT
  order_id,
  ANY_VALUE(customer_id) AS customer_id,
  ANY_VALUE(customer_region) AS customer_region,
  ANY_VALUE(order_ts) AS order_ts,
  ROUND(SUM(revenue), 2) AS order_total_revenue,
  COUNT(*) AS line_count,
  ARRAY_AGG(
    STRUCT(
      line_no,
      product_id,
      product_category,
      quantity,
      ROUND(revenue, 2) AS line_revenue
    )
    ORDER BY line_no
  ) AS lines
FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`
GROUP BY order_id;

-- Query 7 (Q5, UNNEST): Category revenue and order reach from nested order lines
SELECT
  l.product_category,
  COUNT(*) AS unnested_line_count,
  COUNT(DISTINCT o.order_id) AS distinct_orders_with_category,
  ROUND(SUM(l.line_revenue), 2) AS unnested_revenue
FROM `comp5012-assessment2-517514.retail_capstone.v_orders_nested` AS o
CROSS JOIN UNNEST(o.lines) AS l
GROUP BY l.product_category
ORDER BY unnested_revenue DESC;

-- ----------------------------------------------------------------------------
-- STEP 6: OPTIMIZATION COMPARISON (BASELINE VS. OPTIMIZED QUERY)
-- ----------------------------------------------------------------------------

-- Query 8A (Baseline): Scans silver_order_lines without partition/date filter
SELECT
  FORMAT_TIMESTAMP('%Y-%m', order_ts) AS order_month,
  ROUND(SUM(revenue), 2) AS total_revenue
FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`
GROUP BY order_month
ORDER BY order_month;

-- Query 8B (Optimized): Applies explicit timestamp range filter and projects only needed columns
SELECT
  FORMAT_TIMESTAMP('%Y-%m', order_ts) AS order_month,
  ROUND(SUM(revenue), 2) AS total_revenue
FROM `comp5012-assessment2-517514.retail_capstone.silver_order_lines`
WHERE order_ts >= TIMESTAMP '2025-01-01 00:00:00 UTC'
  AND order_ts < TIMESTAMP '2026-01-01 00:00:00 UTC'
GROUP BY order_month
ORDER BY order_month;
