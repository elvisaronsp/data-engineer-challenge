

--Validation Script

\echo '=== VALIDATION START ==='

-- 1. Row counts (quick overview)
\echo '\n-- STAGING LAYER COUNTS --'
SELECT 'staging.customers'           AS table_name, COUNT(*) FROM staging.customers
UNION ALL SELECT 'staging.orders',   COUNT(*) FROM staging.orders
UNION ALL SELECT 'staging.order_items', COUNT(*) FROM staging.order_items
UNION ALL SELECT 'staging.product_descriptions', COUNT(*) FROM staging.product_descriptions
UNION ALL SELECT 'staging.currency_rates', COUNT(*) FROM staging.currency_rates
ORDER BY table_name;

\echo '\n-- DATA WAREHOUSE LAYER COUNTS --'
SELECT 'dw.dim_customer' AS table_name, COUNT(*) FROM dw.dim_customer
UNION ALL SELECT 'dw.dim_product', COUNT(*) FROM dw.dim_product
UNION ALL SELECT 'dw.dim_date', COUNT(*) FROM dw.dim_date
UNION ALL SELECT 'dw.dim_time', COUNT(*) FROM dw.dim_time
UNION ALL SELECT 'dw.fact_order_line', COUNT(*) FROM dw.fact_order_line
UNION ALL SELECT 'dw.fact_order_hourly', COUNT(*) FROM dw.fact_order_hourly
ORDER BY table_name;

-- 2. Sampling data from facts
\echo '\n-- FACT ORDER LINE SAMPLE (USD converted) --'
SELECT order_id, order_item_id, quantity, unit_price_usd, total_price_usd, created_at
FROM dw.fact_order_line
ORDER BY created_at DESC
LIMIT 5;

\echo '\n-- FACT ORDER HOURLY SAMPLE --'
SELECT date_key, time_key, total_orders, total_revenue_usd, items_sold
FROM dw.fact_order_hourly
ORDER BY date_key DESC, time_key DESC
LIMIT 5;

-- 3. Sanity metrics
\echo '\n-- AGGREGATE CHECKS --'
SELECT
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(total_price_usd)::NUMERIC(18,2) AS total_revenue_usd,
    SUM(quantity) AS total_items
FROM dw.fact_order_line;

\echo '\n-- AGGREGATED HOURLY TOTALS (should match fact_order_line sums) --'
SELECT
    SUM(total_orders) AS total_orders,
    SUM(total_revenue_usd)::NUMERIC(18,2) AS total_revenue_usd,
    SUM(items_sold) AS total_items
FROM dw.fact_order_hourly;

\echo '\n=== VALIDATION COMPLETE ==='
