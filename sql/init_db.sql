CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS bronze.orders_raw (
    ingestion_id BIGSERIAL PRIMARY KEY,
    source_file_name TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    order_id TEXT,
    customer_id TEXT,
    order_status TEXT,
    order_purchase_timestamp TEXT,
    order_approved_at TEXT,
    order_delivered_carrier_date TEXT,
    order_delivered_customer_date TEXT,
    order_estimated_delivery_date TEXT
);

CREATE TABLE IF NOT EXISTS bronze.customers_raw (
    ingestion_id BIGSERIAL PRIMARY KEY,
    source_file_name TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    customer_id TEXT,
    customer_unique_id TEXT,
    customer_zip_code_prefix TEXT,
    customer_city TEXT,
    customer_state TEXT
);

CREATE TABLE IF NOT EXISTS bronze.order_items_raw (
    ingestion_id BIGSERIAL PRIMARY KEY,
    source_file_name TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    order_id TEXT,
    order_item_id TEXT,
    product_id TEXT,
    seller_id TEXT,
    shipping_limit_date TEXT,
    price TEXT,
    freight_value TEXT
);

CREATE TABLE IF NOT EXISTS silver.customers_cleaned (
    customer_id TEXT PRIMARY KEY,
    customer_unique_id TEXT NOT NULL,
    customer_zip_code_prefix INTEGER,
    customer_city TEXT,
    customer_state TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (customer_unique_id)
);

CREATE TABLE IF NOT EXISTS silver.orders_cleaned (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES silver.customers_cleaned(customer_id),
    order_status TEXT NOT NULL,
    order_purchase_ts TIMESTAMPTZ NOT NULL,
    order_approved_ts TIMESTAMPTZ,
    order_delivered_carrier_ts TIMESTAMPTZ,
    order_delivered_customer_ts TIMESTAMPTZ,
    order_estimated_delivery_ts TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS silver.order_items_cleaned (
    order_id TEXT NOT NULL REFERENCES silver.orders_cleaned(order_id),
    order_item_id INTEGER NOT NULL,
    product_id TEXT NOT NULL,
    seller_id TEXT,
    shipping_limit_ts TIMESTAMPTZ,
    price NUMERIC(12,2) NOT NULL CHECK (price >= 0),
    freight_value NUMERIC(12,2) NOT NULL CHECK (freight_value >= 0),
    line_revenue NUMERIC(14,2) GENERATED ALWAYS AS (price + freight_value) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, order_item_id)
);

CREATE INDEX IF NOT EXISTS idx_orders_cleaned_purchase_ts
    ON silver.orders_cleaned(order_purchase_ts);
CREATE INDEX IF NOT EXISTS idx_orders_cleaned_customer
    ON silver.orders_cleaned(customer_id);
CREATE INDEX IF NOT EXISTS idx_order_items_cleaned_product
    ON silver.order_items_cleaned(product_id);

CREATE TABLE IF NOT EXISTS gold.top_products (
    as_of_date DATE NOT NULL,
    product_id TEXT NOT NULL,
    total_revenue NUMERIC(14,2) NOT NULL,
    total_orders BIGINT NOT NULL,
    total_items BIGINT NOT NULL,
    PRIMARY KEY (as_of_date, product_id)
);

CREATE TABLE IF NOT EXISTS gold.top_customers (
    as_of_date DATE NOT NULL,
    customer_id TEXT NOT NULL,
    customer_unique_id TEXT NOT NULL,
    total_spend NUMERIC(14,2) NOT NULL,
    total_orders BIGINT NOT NULL,
    avg_order_value NUMERIC(14,2) NOT NULL,
    PRIMARY KEY (as_of_date, customer_id)
);

CREATE TABLE IF NOT EXISTS silver.rejected_records (
    rejected_id BIGSERIAL PRIMARY KEY,
    source_layer TEXT NOT NULL,
    source_table TEXT NOT NULL,
    rejection_reason TEXT NOT NULL,
    payload JSONB,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
