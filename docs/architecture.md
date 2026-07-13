# Architecture and decisions

## Data flow

1. Airflow retrieves all synthetic carts and the product catalog from DummyJSON.
2. Pandas normalizes order headers, order lines and products, and assigns reproducible order dates across a 30-day window.
3. PyArrow writes three Snappy-compressed Parquet objects to a date-partitioned MinIO landing zone.
4. The load task replaces the current snapshot in distributed Greenplum raw tables.
5. dbt validates freshness and financial integrity, then builds KPI, category and product marts.
6. The publish task refreshes three ClickHouse serving tables.
7. Superset automatically registers the tables and builds a four-chart sales dashboard.

## Data layers

| Layer | Storage | Purpose |
| --- | --- | --- |
| Landing | MinIO Parquet | Replayable snapshot of source orders and products |
| Raw | Greenplum tables | Typed orders, order items and catalog records |
| Stage | dbt views | Clean financial fields and item-to-category join |
| Mart | dbt tables | Business-ready KPI, category and product aggregates |
| Serving | ClickHouse | Low-latency analytical queries |
| BI | Apache Superset | Revenue, discount, category and product reporting |

## Financial definitions

- **GMV** is the sum of item totals before discounts.
- **Net revenue** is the synthetic checkout total after item discounts.
- **Discount amount** is GMV minus net revenue.
- **Average order value** is net revenue divided by order count.
- **Discount rate** is discount amount divided by GMV.

The reconciliation test enforces `GMV = net revenue + discount amount` within a two-cent tolerance.

## Delivery semantics

The pipeline provides idempotent at-least-once delivery. Airflow may repeat tasks, so Parquet keys use the snapshot date, Greenplum deletes and reloads that partition inside one transaction, and ClickHouse is refreshed from dbt marts.

## Production evolution

For production, source change events could move through Kafka, snapshots could become immutable CDC records, secrets would move to a vault, and ClickHouse refreshes would use partition exchange. The synthetic API would be replaced by an authenticated commerce platform or ERP source without changing the layer boundaries.
