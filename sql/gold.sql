TRUNCATE TABLE gold.top_products;
TRUNCATE TABLE gold.top_customers;

INSERT INTO gold.top_products (as_of_date, product_id, total_revenue, total_orders, total_items)
SELECT
    CURRENT_DATE AS as_of_date,
    oi.product_id,
    ROUND(SUM(oi.line_revenue), 2) AS total_revenue,
    COUNT(DISTINCT oi.order_id) AS total_orders,
    COUNT(*) AS total_items
FROM silver.order_items_cleaned oi
JOIN silver.orders_cleaned o ON o.order_id = oi.order_id
GROUP BY oi.product_id
ORDER BY total_revenue DESC
LIMIT 10;

INSERT INTO gold.top_customers (as_of_date, customer_id, customer_unique_id, total_spend, total_orders, avg_order_value)
SELECT
    CURRENT_DATE AS as_of_date,
    c.customer_id,
    c.customer_unique_id,
    ROUND(SUM(oi.line_revenue), 2) AS total_spend,
    COUNT(DISTINCT o.order_id) AS total_orders,
    ROUND(SUM(oi.line_revenue) / NULLIF(COUNT(DISTINCT o.order_id), 0), 2) AS avg_order_value
FROM silver.orders_cleaned o
JOIN silver.order_items_cleaned oi ON oi.order_id = o.order_id
JOIN silver.customers_cleaned c ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.customer_unique_id
ORDER BY total_spend DESC
LIMIT 10;
