# DB Architecture (High Level + ERD)

## High-Level Medallion Architecture

```mermaid
flowchart LR
    A[CSV Files<br/>orders, customers, order_items] --> B[Bronze Layer<br/>Raw landing tables]
    B --> C[Silver Layer<br/>Cleaned and validated tables]
    C --> D[Gold Layer<br/>Business aggregates]

    E[Data Quality Rules<br/>dedup, null checks, type casting, FK checks] --> C
    C --> F[Rejected Records<br/>silver.rejected_records]
```

## ERD

```mermaid
erDiagram
    BRONZE_ORDERS_RAW {
        BIGSERIAL ingestion_id PK
        TEXT source_file_name
        TIMESTAMPTZ ingested_at
        TEXT order_id
        TEXT customer_id
        TEXT order_status
        TEXT order_purchase_timestamp
        TEXT order_approved_at
        TEXT order_delivered_carrier_date
        TEXT order_delivered_customer_date
        TEXT order_estimated_delivery_date
    }

    BRONZE_CUSTOMERS_RAW {
        BIGSERIAL ingestion_id PK
        TEXT source_file_name
        TIMESTAMPTZ ingested_at
        TEXT customer_id
        TEXT customer_unique_id
        TEXT customer_zip_code_prefix
        TEXT customer_city
        TEXT customer_state
    }

    BRONZE_ORDER_ITEMS_RAW {
        BIGSERIAL ingestion_id PK
        TEXT source_file_name
        TIMESTAMPTZ ingested_at
        TEXT order_id
        TEXT order_item_id
        TEXT product_id
        TEXT seller_id
        TEXT shipping_limit_date
        TEXT price
        TEXT freight_value
    }

    SILVER_CUSTOMERS_CLEANED {
        TEXT customer_id PK
        TEXT customer_unique_id UK
        INTEGER customer_zip_code_prefix
        TEXT customer_city
        TEXT customer_state
        TIMESTAMPTZ created_at
    }

    SILVER_ORDERS_CLEANED {
        TEXT order_id PK
        TEXT customer_id FK
        TEXT order_status
        TIMESTAMPTZ order_purchase_ts
        TIMESTAMPTZ order_approved_ts
        TIMESTAMPTZ order_delivered_carrier_ts
        TIMESTAMPTZ order_delivered_customer_ts
        TIMESTAMPTZ order_estimated_delivery_ts
        TIMESTAMPTZ created_at
    }

    SILVER_ORDER_ITEMS_CLEANED {
        TEXT order_id PK, FK
        INTEGER order_item_id PK
        TEXT product_id
        TEXT seller_id
        TIMESTAMPTZ shipping_limit_ts
        NUMERIC price
        NUMERIC freight_value
        NUMERIC line_revenue
        TIMESTAMPTZ created_at
    }

    SILVER_REJECTED_RECORDS {
        BIGSERIAL rejected_id PK
        TEXT source_layer
        TEXT source_table
        TEXT rejection_reason
        JSONB payload
        TIMESTAMPTZ rejected_at
    }

    GOLD_TOP_PRODUCTS {
        DATE as_of_date PK
        TEXT product_id PK
        NUMERIC total_revenue
        BIGINT total_orders
        BIGINT total_items
    }

    GOLD_TOP_CUSTOMERS {
        DATE as_of_date PK
        TEXT customer_id PK
        TEXT customer_unique_id
        NUMERIC total_spend
        BIGINT total_orders
        NUMERIC avg_order_value
    }

    SILVER_CUSTOMERS_CLEANED ||--o{ SILVER_ORDERS_CLEANED : "customer_id"
    SILVER_ORDERS_CLEANED ||--o{ SILVER_ORDER_ITEMS_CLEANED : "order_id"
    SILVER_CUSTOMERS_CLEANED ||--o{ GOLD_TOP_CUSTOMERS : "customer_id (derived)"
    SILVER_ORDER_ITEMS_CLEANED ||--o{ GOLD_TOP_PRODUCTS : "product_id (derived)"
```
