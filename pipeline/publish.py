import clickhouse_connect
import psycopg2

from pipeline.config import setting


MARTS = {
    "daily_sales_kpis": {
        "columns": ["order_date", "orders_count", "customers_count", "units_sold", "gross_merchandise_value", "net_revenue", "discount_amount", "average_order_value", "discount_rate_pct"],
        "ddl": """order_date Date, orders_count UInt32, customers_count UInt32,
            units_sold UInt32, gross_merchandise_value Float64, net_revenue Float64,
            discount_amount Float64, average_order_value Float64, discount_rate_pct Float64""",
        "order": "order_date",
    },
    "category_sales": {
        "columns": ["order_date", "category", "orders_count", "units_sold", "gross_merchandise_value", "net_revenue", "discount_amount"],
        "ddl": """order_date Date, category LowCardinality(String), orders_count UInt32,
            units_sold UInt32, gross_merchandise_value Float64, net_revenue Float64, discount_amount Float64""",
        "order": "(order_date, category)",
    },
    "product_sales": {
        "columns": ["order_date", "product_id", "product_name", "category", "orders_count", "units_sold", "net_revenue"],
        "ddl": """order_date Date, product_id UInt32, product_name String,
            category LowCardinality(String), orders_count UInt32, units_sold UInt32, net_revenue Float64""",
        "order": "(order_date, product_id)",
    },
}


def publish_to_clickhouse() -> int:
    with psycopg2.connect(
        host=setting("GREENPLUM_HOST", "localhost"), port=int(setting("GREENPLUM_PORT", "5433")),
        user=setting("GREENPLUM_USER", "gpadmin"), password=setting("GREENPLUM_PASSWORD", "gpadmin"),
        dbname=setting("GREENPLUM_DB", "sales"),
    ) as source:
        client = clickhouse_connect.get_client(
            host=setting("CLICKHOUSE_HOST", "localhost"),
            port=int(setting("CLICKHOUSE_PORT", "8123")),
            username=setting("CLICKHOUSE_USER", "default"),
            password=setting("CLICKHOUSE_PASSWORD", "clickhouse"),
        )
        client.command("CREATE DATABASE IF NOT EXISTS analytics")
        loaded = 0
        with source.cursor() as cursor:
            for name, config in MARTS.items():
                cursor.execute(f"SELECT {', '.join(config['columns'])} FROM marts.{name}")
                rows = cursor.fetchall()
                client.command(
                    f"CREATE TABLE IF NOT EXISTS analytics.{name} ({config['ddl']}) "
                    f"ENGINE = MergeTree ORDER BY {config['order']}"
                )
                client.command(f"TRUNCATE TABLE analytics.{name}")
                if rows:
                    client.insert(f"analytics.{name}", rows, column_names=config["columns"])
                loaded += len(rows)
    return loaded
