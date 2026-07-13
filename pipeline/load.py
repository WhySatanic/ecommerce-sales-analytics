from io import BytesIO

import boto3
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from pipeline.config import setting


TABLES = {
    "orders": {
        "columns": ["snapshot_date", "order_date", "order_id", "customer_id", "gross_amount", "net_revenue", "discount_amount", "total_products", "total_quantity", "ingested_at"],
        "ddl": """CREATE TABLE IF NOT EXISTS raw.sales_orders (
            snapshot_date date, order_date date, order_id integer, customer_id integer,
            gross_amount numeric(14,2), net_revenue numeric(14,2), discount_amount numeric(14,2),
            total_products integer, total_quantity integer, ingested_at timestamptz,
            PRIMARY KEY (snapshot_date, order_id)
        ) DISTRIBUTED BY (order_id)""",
        "table": "raw.sales_orders",
        "key": "snapshot_date, order_id",
    },
    "order_items": {
        "columns": ["snapshot_date", "order_date", "order_id", "line_number", "customer_id", "product_id", "product_name", "unit_price", "quantity", "gross_amount", "discount_pct", "net_revenue", "ingested_at"],
        "ddl": """CREATE TABLE IF NOT EXISTS raw.sales_order_items (
            snapshot_date date, order_date date, order_id integer, line_number integer, customer_id integer, product_id integer,
            product_name text, unit_price numeric(14,2), quantity integer, gross_amount numeric(14,2),
            discount_pct numeric(8,2), net_revenue numeric(14,2), ingested_at timestamptz,
            PRIMARY KEY (snapshot_date, order_id, line_number)
        ) DISTRIBUTED BY (order_id)""",
        "table": "raw.sales_order_items",
        "key": "snapshot_date, order_id, line_number",
    },
    "products": {
        "columns": ["product_id", "product_name", "category", "price", "discount_pct", "rating", "stock", "brand", "snapshot_date", "ingested_at"],
        "ddl": """CREATE TABLE IF NOT EXISTS raw.product_catalog (
            product_id integer, product_name text, category text, price numeric(14,2),
            discount_pct numeric(8,2), rating numeric(4,2), stock integer, brand text,
            snapshot_date date, ingested_at timestamptz,
            PRIMARY KEY (snapshot_date, product_id)
        ) DISTRIBUTED BY (product_id)""",
        "table": "raw.product_catalog",
        "key": "snapshot_date, product_id",
    },
}


def load_to_greenplum(object_keys: dict[str, str]) -> int:
    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://{setting('MINIO_ENDPOINT', 'localhost:9000')}",
        aws_access_key_id=setting("MINIO_ROOT_USER", "minio"),
        aws_secret_access_key=setting("MINIO_ROOT_PASSWORD", "minio123"),
    )
    connection_options = {
        "host": setting("GREENPLUM_HOST", "localhost"),
        "port": int(setting("GREENPLUM_PORT", "5433")),
        "user": setting("GREENPLUM_USER", "gpadmin"),
        "password": setting("GREENPLUM_PASSWORD", "gpadmin"),
    }
    database = setting("GREENPLUM_DB", "sales")
    try:
        psycopg2.connect(dbname=database, **connection_options).close()
    except psycopg2.OperationalError:
        admin = psycopg2.connect(dbname="postgres", **connection_options)
        admin.autocommit = True
        with admin.cursor() as cursor:
            cursor.execute(f'CREATE DATABASE "{database}"')
        admin.close()

    with psycopg2.connect(dbname=database, **connection_options) as connection:
        with connection.cursor() as cursor:
            cursor.execute("CREATE SCHEMA IF NOT EXISTS raw")
            loaded = 0
            for name, key in object_keys.items():
                config = TABLES[name]
                body = s3.get_object(Bucket=setting("MINIO_BUCKET", "sales-raw"), Key=key)["Body"].read()
                frame = pd.read_parquet(BytesIO(body))
                cursor.execute(config["ddl"])
                snapshot_date = frame["snapshot_date"].iloc[0]
                cursor.execute(f"DELETE FROM {config['table']} WHERE snapshot_date = %s", (snapshot_date,))
                execute_values(
                    cursor,
                    f"INSERT INTO {config['table']} ({', '.join(config['columns'])}) VALUES %s",
                    list(frame[config["columns"]].itertuples(index=False, name=None)),
                )
                loaded += len(frame)
    return loaded
