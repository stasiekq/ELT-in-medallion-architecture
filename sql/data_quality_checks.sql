-- Missing critical fields in Bronze
SELECT 'orders_missing_customer_or_order' AS check_name, COUNT(*) AS bad_rows
FROM bronze.orders_raw
WHERE customer_id IS NULL OR customer_id = '' OR order_id IS NULL OR order_id = ''
UNION ALL
SELECT 'order_items_missing_price_or_order', COUNT(*)
FROM bronze.order_items_raw
WHERE price IS NULL OR price = '' OR order_id IS NULL OR order_id = '';

-- Duplicate business keys in Bronze
SELECT 'duplicate_orders_raw' AS check_name, COUNT(*) AS duplicate_groups
FROM (
    SELECT order_id
    FROM bronze.orders_raw
    GROUP BY order_id
    HAVING COUNT(*) > 1
) d
UNION ALL
SELECT 'duplicate_order_items_raw', COUNT(*)
FROM (
    SELECT order_id, order_item_id
    FROM bronze.order_items_raw
    GROUP BY order_id, order_item_id
    HAVING COUNT(*) > 1
) d;

-- Silver referential integrity check
SELECT 'orphan_order_items_in_silver' AS check_name, COUNT(*) AS bad_rows
FROM silver.order_items_cleaned oi
LEFT JOIN silver.orders_cleaned o ON o.order_id = oi.order_id
WHERE o.order_id IS NULL;
