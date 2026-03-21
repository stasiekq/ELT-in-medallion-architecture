import csv
import os
from datetime import datetime
from pathlib import Path

import psycopg2
from dotenv import load_dotenv


ROOT_DIR = Path(__file__).resolve().parent
SOURCE_DIR = ROOT_DIR / "source"


def resolve_gold_tables(cur):
    cur.execute(
        """
        SELECT
            to_regclass('gold.top_products')::text,
            to_regclass('gold.top_customers')::text
        """
    )
    products_table, customers_table = cur.fetchone()
    if not products_table or not customers_table:
        raise RuntimeError(
            "Gold tables not found. Expected gold.top_products and gold.top_customers."
        )
    return products_table, customers_table


def get_db_connection():
    load_dotenv()
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "elt_shop"),
        user=os.getenv("DB_USER", "elt_user"),
        password=os.getenv("DB_PASSWORD", "elt_pass"),
    )


def parse_ts(value: str):
    if value is None:
        return None
    value = str(value).strip().strip('"')
    if not value:
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None


def parse_int(value: str):
    if value is None:
        return None
    value = str(value).strip().strip('"')
    if not value:
        return None
    try:
        return int(value)
    except ValueError:
        return None


def parse_float(value: str):
    if value is None:
        return None
    value = str(value).strip().strip('"')
    if not value:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def truncate_bronze(cur):
    cur.execute("TRUNCATE TABLE bronze.orders_raw, bronze.customers_raw, bronze.order_items_raw RESTART IDENTITY")


def load_csv_to_bronze(cur, table_name: str, csv_path: Path, columns: list[str]):
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        rows = []
        for row in reader:
            row_values = [row.get(col) for col in columns]
            rows.append([csv_path.name, *row_values])

    placeholders = ",".join(["%s"] * (len(columns) + 1))
    query = f"INSERT INTO bronze.{table_name} (source_file_name, {', '.join(columns)}) VALUES ({placeholders})"

    cur.executemany(query, rows)


def upsert_silver_customers(cur):
    cur.execute("TRUNCATE TABLE silver.customers_cleaned CASCADE")

    cur.execute(
        """
        WITH normalized AS (
            SELECT
                customer_id,
                COALESCE(NULLIF(customer_unique_id, ''), customer_id) AS normalized_customer_unique_id,
                customer_zip_code_prefix,
                customer_city,
                customer_state,
                ingestion_id
            FROM bronze.customers_raw
            WHERE customer_id IS NOT NULL AND customer_id <> ''
        ),
        ranked AS (
            SELECT
                customer_id,
                normalized_customer_unique_id,
                customer_zip_code_prefix,
                customer_city,
                customer_state,
                ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ingestion_id DESC) AS rn_customer_id,
                ROW_NUMBER() OVER (
                    PARTITION BY normalized_customer_unique_id
                    ORDER BY ingestion_id DESC, customer_id DESC
                ) AS rn_unique_id
            FROM normalized
        )
        INSERT INTO silver.customers_cleaned (
            customer_id,
            customer_unique_id,
            customer_zip_code_prefix,
            customer_city,
            customer_state
        )
        SELECT
            customer_id,
            normalized_customer_unique_id,
            CASE
                WHEN customer_zip_code_prefix ~ '^\\d+$' THEN customer_zip_code_prefix::INTEGER
                ELSE NULL
            END,
            NULLIF(customer_city, ''),
            NULLIF(customer_state, '')
        FROM ranked
        WHERE rn_customer_id = 1
          AND rn_unique_id = 1;
        """
    )


def build_silver_orders(cur):
    cur.execute("TRUNCATE TABLE silver.orders_cleaned CASCADE")

    cur.execute(
        """
        WITH dedup AS (
            SELECT
                order_id,
                customer_id,
                order_status,
                order_purchase_timestamp,
                order_approved_at,
                order_delivered_carrier_date,
                order_delivered_customer_date,
                order_estimated_delivery_date,
                ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ingestion_id DESC) AS rn
            FROM bronze.orders_raw
        )
        INSERT INTO silver.orders_cleaned (
            order_id,
            customer_id,
            order_status,
            order_purchase_ts,
            order_approved_ts,
            order_delivered_carrier_ts,
            order_delivered_customer_ts,
            order_estimated_delivery_ts
        )
        SELECT
            d.order_id,
            d.customer_id,
            d.order_status,
            d.order_purchase_timestamp::timestamptz,
            NULLIF(d.order_approved_at, '')::timestamptz,
            NULLIF(d.order_delivered_carrier_date, '')::timestamptz,
            NULLIF(d.order_delivered_customer_date, '')::timestamptz,
            NULLIF(d.order_estimated_delivery_date, '')::timestamptz
        FROM dedup d
        JOIN silver.customers_cleaned c ON c.customer_id = d.customer_id
        WHERE d.rn = 1
          AND d.order_id IS NOT NULL
          AND d.order_id <> ''
          AND d.customer_id IS NOT NULL
          AND d.customer_id <> ''
          AND d.order_purchase_timestamp ~ '^\\d{4}-\\d{2}-\\d{2}';
        """
    )

    cur.execute(
        """
        INSERT INTO silver.rejected_records (source_layer, source_table, rejection_reason, payload)
        SELECT
            'bronze',
            'orders_raw',
            'Missing key fields, unknown customer, or invalid purchase timestamp',
            to_jsonb(x)
        FROM (
            SELECT d.*
            FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ingestion_id DESC) AS rn
                FROM bronze.orders_raw
            ) d
            LEFT JOIN silver.customers_cleaned c ON c.customer_id = d.customer_id
            WHERE d.rn = 1
              AND (
                    d.order_id IS NULL OR d.order_id = ''
                 OR d.customer_id IS NULL OR d.customer_id = ''
                 OR c.customer_id IS NULL
                 OR d.order_purchase_timestamp IS NULL
                 OR d.order_purchase_timestamp = ''
                 OR d.order_purchase_timestamp !~ '^\\d{4}-\\d{2}-\\d{2}'
              )
        ) x;
        """
    )


def build_silver_order_items(cur):
    cur.execute("TRUNCATE TABLE silver.order_items_cleaned")

    cur.execute(
        """
        WITH dedup AS (
            SELECT
                order_id,
                order_item_id,
                product_id,
                seller_id,
                shipping_limit_date,
                price,
                freight_value,
                ROW_NUMBER() OVER (
                    PARTITION BY order_id, order_item_id
                    ORDER BY ingestion_id DESC
                ) AS rn
            FROM bronze.order_items_raw
        )
        INSERT INTO silver.order_items_cleaned (
            order_id,
            order_item_id,
            product_id,
            seller_id,
            shipping_limit_ts,
            price,
            freight_value
        )
        SELECT
            d.order_id,
            d.order_item_id::INTEGER,
            d.product_id,
            NULLIF(d.seller_id, ''),
            NULLIF(d.shipping_limit_date, '')::timestamptz,
            d.price::NUMERIC(12,2),
            d.freight_value::NUMERIC(12,2)
        FROM dedup d
        JOIN silver.orders_cleaned o ON o.order_id = d.order_id
        WHERE d.rn = 1
          AND d.order_id IS NOT NULL
          AND d.order_id <> ''
          AND d.order_item_id ~ '^\\d+$'
          AND d.product_id IS NOT NULL
          AND d.product_id <> ''
          AND d.price ~ '^\\d+(\\.\\d+)?$'
          AND d.freight_value ~ '^\\d+(\\.\\d+)?$';
        """
    )

    cur.execute(
        """
        INSERT INTO silver.rejected_records (source_layer, source_table, rejection_reason, payload)
        SELECT
            'bronze',
            'order_items_raw',
            'Missing keys, invalid numeric format, or order not found',
            to_jsonb(x)
        FROM (
            SELECT d.*
            FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id, order_item_id ORDER BY ingestion_id DESC) AS rn
                FROM bronze.order_items_raw
            ) d
            LEFT JOIN silver.orders_cleaned o ON o.order_id = d.order_id
            WHERE d.rn = 1
              AND (
                    d.order_id IS NULL OR d.order_id = ''
                 OR d.order_item_id IS NULL OR d.order_item_id !~ '^\\d+$'
                 OR d.product_id IS NULL OR d.product_id = ''
                 OR d.price IS NULL OR d.price !~ '^\\d+(\\.\\d+)?$'
                 OR d.freight_value IS NULL OR d.freight_value !~ '^\\d+(\\.\\d+)?$'
                 OR o.order_id IS NULL
              )
        ) x;
        """
    )


def run_gold_layer(cur):
    sql_path = ROOT_DIR / "sql" / "gold.sql"
    cur.execute(sql_path.read_text(encoding="utf-8"))


def get_table_count(cur, table_name: str) -> int:
    cur.execute(f"SELECT COUNT(*) FROM {table_name}")
    return cur.fetchone()[0]


def print_table(title: str, headers: list[str], rows: list[tuple]):
    print(f"\n{title}")
    if not rows:
        print("No rows found.")
        return

    string_rows = []
    for row in rows:
        formatted = []
        for value in row:
            if isinstance(value, float):
                formatted.append(f"{value:.2f}")
            elif hasattr(value, "quantize"):
                formatted.append(f"{value:,.2f}")
            else:
                formatted.append(str(value))
        string_rows.append(formatted)

    widths = [len(h) for h in headers]
    for row in string_rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))

    header_line = " | ".join(headers[i].ljust(widths[i]) for i in range(len(headers)))
    separator = "-+-".join("-" * widths[i] for i in range(len(headers)))
    print(header_line)
    print(separator)
    for row in string_rows:
        print(" | ".join(row[i].ljust(widths[i]) for i in range(len(headers))))


def print_preview(cur, products_table: str, customers_table: str):
    print("\nTop 10 products by revenue (all available data):")
    cur.execute(
        f"""
        SELECT product_id, total_revenue, total_orders, total_items
        FROM {products_table}
        ORDER BY total_revenue DESC;
        """
    )
    products = cur.fetchall()
    print_table(
        "Products",
        ["product_id", "total_revenue", "total_orders", "total_items"],
        products,
    )

    print("\nTop 10 customers by total spend (all available data):")
    cur.execute(
        f"""
        SELECT customer_id, customer_unique_id, total_spend, total_orders, avg_order_value
        FROM {customers_table}
        ORDER BY total_spend DESC;
        """
    )
    customers = cur.fetchall()
    print_table(
        "Customers",
        ["customer_id", "customer_unique_id", "total_spend", "total_orders", "avg_order_value"],
        customers,
    )


def main():
    print("Starting ELT pipeline...")
    print(f"Source directory: {SOURCE_DIR}")
    conn = get_db_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                print("Connected to PostgreSQL.")
                cur.execute("TRUNCATE TABLE silver.rejected_records RESTART IDENTITY")
                print("Reset quarantine table: silver.rejected_records")

                truncate_bronze(cur)
                print("Truncated Bronze raw tables.")

                print("Loading CSV -> bronze.orders_raw ...")
                load_csv_to_bronze(
                    cur,
                    "orders_raw",
                    SOURCE_DIR / "olist_orders_dataset.csv",
                    [
                        "order_id",
                        "customer_id",
                        "order_status",
                        "order_purchase_timestamp",
                        "order_approved_at",
                        "order_delivered_carrier_date",
                        "order_delivered_customer_date",
                        "order_estimated_delivery_date",
                    ],
                )
                print(f"Loaded rows: {get_table_count(cur, 'bronze.orders_raw')}")

                print("Loading CSV -> bronze.customers_raw ...")
                load_csv_to_bronze(
                    cur,
                    "customers_raw",
                    SOURCE_DIR / "olist_customers_dataset.csv",
                    [
                        "customer_id",
                        "customer_unique_id",
                        "customer_zip_code_prefix",
                        "customer_city",
                        "customer_state",
                    ],
                )
                print(f"Loaded rows: {get_table_count(cur, 'bronze.customers_raw')}")

                print("Loading CSV -> bronze.order_items_raw ...")
                load_csv_to_bronze(
                    cur,
                    "order_items_raw",
                    SOURCE_DIR / "olist_order_items_dataset.csv",
                    [
                        "order_id",
                        "order_item_id",
                        "product_id",
                        "seller_id",
                        "shipping_limit_date",
                        "price",
                        "freight_value",
                    ],
                )
                print(f"Loaded rows: {get_table_count(cur, 'bronze.order_items_raw')}")

                print("Building Silver customers...")
                upsert_silver_customers(cur)
                print(f"silver.customers_cleaned rows: {get_table_count(cur, 'silver.customers_cleaned')}")

                print("Building Silver orders...")
                build_silver_orders(cur)
                print(f"silver.orders_cleaned rows: {get_table_count(cur, 'silver.orders_cleaned')}")

                print("Building Silver order items...")
                build_silver_order_items(cur)
                print(f"silver.order_items_cleaned rows: {get_table_count(cur, 'silver.order_items_cleaned')}")

                print("Building Gold analytics tables...")
                run_gold_layer(cur)
                products_table, customers_table = resolve_gold_tables(cur)
                print(f"{products_table} rows: {get_table_count(cur, products_table)}")
                print(f"{customers_table} rows: {get_table_count(cur, customers_table)}")
                print(f"Rejected rows captured: {get_table_count(cur, 'silver.rejected_records')}")

                print_preview(cur, products_table, customers_table)

        print("\nELT pipeline finished successfully.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
