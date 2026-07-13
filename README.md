# E-commerce Sales Analytics Pipeline

[![CI](https://github.com/WhySatanic/ecommerce-sales-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/WhySatanic/ecommerce-sales-analytics/actions/workflows/ci.yml)

Production-shaped data engineering project that converts synthetic e-commerce orders into financial marts and an automatically provisioned BI dashboard.

![Superset sales dashboard](docs/dashboard.png)

```mermaid
flowchart LR
    API[DummyJSON Carts + Products] --> S3[MinIO / Parquet]
    S3 --> GP[(Greenplum raw)]
    GP --> DBT[dbt stage + marts]
    DBT --> CH[(ClickHouse)]
    CH --> BI[Apache Superset]
    AF[Airflow] -. orchestrates .-> API
    AF -. orchestrates .-> S3
    AF -. orchestrates .-> GP
    AF -. orchestrates .-> DBT
    AF -. orchestrates .-> CH
    PG[(PostgreSQL)] --- AF
    SPG[(Superset PostgreSQL)] --- BI
    REDIS[(Redis)] --- BI
```

## Business questions

The project models a fictional online retailer and answers practical questions:

- What are GMV, net revenue and total discount amount?
- How do orders, customers and units change over time?
- What is the average order value and effective discount rate?
- Which product categories generate the most revenue?
- Which products lead by units and net revenue?
- Do order-level financial totals reconcile?

## What the pipeline demonstrates

- Airflow 3 orchestration, retries and execution metadata;
- paginated public API ingestion with transient-error backoff;
- partitioned Parquet landing zone in S3-compatible MinIO;
- separate order, order-item and product raw models in Greenplum;
- dbt staging, financial marts, freshness and reconciliation tests;
- ClickHouse serving tables for fast analytical reads;
- an automatically provisioned Superset database, datasets, charts and dashboard;
- container health checks and GitHub Actions validation.

## Financial marts

| Mart | Grain | Main metrics |
| --- | --- | --- |
| `daily_sales_kpis` | order date | orders, customers, units, GMV, revenue, discounts, AOV |
| `category_sales` | order date and category | orders, units, GMV, revenue, discounts |
| `product_sales` | order date and product | orders, units and revenue |

The source is synthetic. DummyJSON carts represent fictional orders; the pipeline derives a deterministic 30-day `order_date` distribution and keeps the ingestion date as `snapshot_date`. This produces reproducible trends without pretending the data belongs to a real company.

## Quick start

Requirements: Docker Desktop, Docker Compose and about 10 GB of available RAM.

```bash
cp .env.example .env
docker compose up airflow-init
docker compose up -d
```

Open Airflow at [localhost:8081](http://localhost:8081) and trigger `ecommerce_sales_pipeline`. Superset provisions the dashboard at [localhost:8082/superset/dashboard/ecommerce-sales](http://localhost:8082/superset/dashboard/ecommerce-sales/) with `admin` / `admin`. MinIO Console is available at [localhost:9011](http://localhost:9011) with `minio` / `minio123`.

Query a financial mart directly:

```bash
curl -u default:clickhouse \
  'http://localhost:8123/?query=SELECT%20*%20FROM%20analytics.daily_sales_kpis%20ORDER%20BY%20order_date%20DESC'
```

Stop the stack while preserving data with `docker compose down`. Use `docker compose down --volumes` for a complete reset.

## Reliability and quality

- HTTP requests retry rate limits and transient 5xx errors.
- Object keys and database grains are deterministic per snapshot.
- Raw snapshot partitions are replaced transactionally on a rerun.
- dbt checks freshness, required keys, non-negative revenue and financial reconciliation.
- ClickHouse marts are rebuilt from the authoritative dbt layer.
- Superset waits for all marts and provisions BI assets idempotently.
- Credentials are environment-driven and runtime data is ignored by Git.

More detail is available in [Architecture and decisions](docs/architecture.md).

## Repository layout

```text
dags/          Airflow orchestration
pipeline/      API extraction, Greenplum loading and ClickHouse publication
dbt/           staging models, marts and financial quality tests
superset/      BI image, configuration and dashboard bootstrap
tests/         unit tests
docs/          architecture notes and dashboard preview
```

Source data is provided by the free [DummyJSON Carts API](https://dummyjson.com/docs/carts) and [Products API](https://dummyjson.com/docs/products).
