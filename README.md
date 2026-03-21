# ELT Process in Medallion Architecture (PostgreSQL + Python)

data source: [https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce?resource=download](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce?resource=download)

This project implements an ELT pipeline for an online shop dataset:

CSV files -> Bronze (raw) -> Silver (cleaned) -> Gold (analytics)

## Problem Statement

The analytical goal is to identify:

- Top 10 products by revenue across all available data.
- Top 10 customers by total spend across all available data.

## Architecture
DB Architecture chart (High Level + ERD): `architecture.md` (mermaid)

- **Bronze**: raw CSV ingestion as-is, with metadata (`source_file_name`, `ingested_at`).
- **Silver**: typed tables with deduplication, null handling, type casting, and key constraints.
- **Gold**: business-ready aggregates for product and customer ranking.

### Table Design Highlights

- PK/FK and `NOT NULL` constraints in Silver.
- `CHECK` constraints for non-negative price/freight.
- `silver.rejected_records` stores rows that fail quality checks.
- Gold tables are snapshot-style using `as_of_date`.

## Data Quality Risks

1. Missing key fields (`customer_id`, `order_id`, `price`) due to ingestion errors.
2. Duplicate orders/order items from repeated loads.
3. Incoherent timestamp formats/timezones causing wrong analytical windows.
4. Referential gaps (items without parent orders) from partial ingestion.
5. Schema drift (CSV header/type changes over time).

## Project Structure

- `docker-compose.yml` - Postgres service
- `sql/init_db.sql` - schemas/tables/constraints/indexes
- `sql/gold.sql` - top 10 analytics queries
- `sql/data_quality_checks.sql` - validation checks
- `pipeline.py` - Bronze load + Silver transform + Gold load

## Run Instructions

0. Make sure that [test data](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce?resource=download) is in place. Should look like that:
```text
source/
|-- olist_customers_dataset.csv
|-- olist_orders_dataset.csv
`-- olist_order_items_dataset.csv
```

1. Start services:

```bash
docker compose up -d
```

2. Create Python environment and install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

3. Set environment variables:

```bash
cp .env.example .env
```

4. Run ELT pipeline:

```bash
python3 pipeline.py
```


## Deliverables Checklist Mapping

- Problem Statement: included in this README.
- DB Architecture: Bronze/Silver/Gold.
- Raw loaded: in `bronze.*_raw`.
- Cleaned tables: in `silver.*_cleaned`.
- Gold JOIN + aggregation: implemented in `sql/gold.sql`.
- Reproducible SQL scripts: included under `sql/`.
- Data quality risks: included above + checks in `sql/data_quality_checks.sql`.
- DB Architecture chart (High Level + ERD): `architecture.md`
