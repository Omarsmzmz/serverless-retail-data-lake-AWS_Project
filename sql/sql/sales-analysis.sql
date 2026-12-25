
-- ==========================================
-- RETAIL SALES ANALYTICS
-- Amazon Athena SQL Queries
-- ==========================================

-- 1. Total revenue by day
SELECT
    year,
    month,
    day,
    SUM(total_amount) AS daily_revenue
FROM retail_analytics.transactions
WHERE year = 2026
  AND month = 12
  AND transaction_status = 'Completed'
GROUP BY year, month, day
ORDER BY day;


-- 2. Top 10 products by revenue
SELECT
    product_id,
    product_category,
    SUM(quantity) AS units_sold,
    SUM(total_amount) AS total_revenue
FROM retail_analytics.transactions
WHERE year = 2026
  AND month = 12
  AND transaction_status = 'Completed'
GROUP BY product_id, product_category
ORDER BY total_revenue DESC
LIMIT 10;


-- 3. Revenue by product category
SELECT
    product_category,
    SUM(total_amount) AS total_revenue,
    SUM(quantity) AS total_units
FROM retail_analytics.transactions
WHERE year = 2026
  AND month = 12
  AND transaction_status = 'Completed'
GROUP BY product_category
ORDER BY total_revenue DESC;


-- 4. Store performance
SELECT
    store_id,
    COUNT(DISTINCT transaction_id) AS transactions,
    SUM(total_amount) AS revenue
FROM retail_analytics.transactions
WHERE year = 2026
  AND month = 12
  AND transaction_status = 'Completed'
GROUP BY store_id
ORDER BY revenue DESC;


-- 5. Payment method analysis
SELECT
    payment_method,
    COUNT(*) AS transaction_count,
    SUM(total_amount) AS revenue
FROM retail_analytics.transactions
WHERE year = 2026
  AND month = 12
  AND transaction_status = 'Completed'
GROUP BY payment_method
ORDER BY revenue DESC;


-- 6. Aggregated dashboard dataset
SELECT
    year,
    month,
    day,
    store_id,
    product_category,
    total_revenue,
    units_sold,
    total_transactions,
    unique_customers
FROM retail_analytics.daily_sales
WHERE year = 2026
  AND month = 12
ORDER BY day, total_revenue DESC;


-- 7. Average transaction value
SELECT
    store_id,
    ROUND(
        SUM(total_amount) /
        NULLIF(COUNT(DISTINCT transaction_id), 0),
        2
    ) AS average_order_value
FROM retail_analytics.transactions
WHERE year = 2026
  AND month = 12
  AND transaction_status = 'Completed'
GROUP BY store_id
ORDER BY average_order_value DESC;
