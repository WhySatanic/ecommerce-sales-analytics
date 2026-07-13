import json
import os
import time
from urllib.parse import quote_plus

import clickhouse_connect


def metric(column_name: str, aggregate: str, label: str) -> dict:
    return {
        "expressionType": "SIMPLE",
        "column": {
            "column_name": column_name,
            "type": "FLOAT64",
            "filterable": True,
            "groupby": True,
            "is_dttm": False,
        },
        "aggregate": aggregate,
        "sqlExpression": None,
        "datasourceWarning": False,
        "hasCustomLabel": True,
        "label": label,
        "optionName": f"metric_{aggregate.lower()}_{column_name}",
    }


CHARTS = [
    (
        "daily_sales_kpis",
        "Revenue and GMV Trend",
        "echarts_timeseries_line",
        {
            "x_axis": "order_date",
            "time_grain_sqla": "P1D",
            "metrics": [
                metric("net_revenue", "SUM", "Net revenue"),
                metric("gross_merchandise_value", "SUM", "GMV"),
            ],
            "show_legend": True,
            "rich_tooltip": True,
            "row_limit": 10000,
        },
    ),
    (
        "daily_sales_kpis",
        "Average Order Value",
        "echarts_timeseries_line",
        {
            "x_axis": "order_date",
            "time_grain_sqla": "P1D",
            "metrics": [metric("average_order_value", "AVG", "Average order value")],
            "show_legend": True,
            "rich_tooltip": True,
            "row_limit": 10000,
        },
    ),
    (
        "category_sales",
        "Net Revenue by Category",
        "echarts_timeseries_bar",
        {
            "x_axis": "order_date",
            "time_grain_sqla": "P1D",
            "groupby": ["category"],
            "metrics": [metric("net_revenue", "SUM", "Net revenue")],
            "show_legend": True,
            "row_limit": 10000,
        },
    ),
    (
        "product_sales",
        "Top Products",
        "table",
        {
            "all_columns": [
                "order_date",
                "product_name",
                "category",
                "units_sold",
                "net_revenue",
            ],
            "order_by_cols": ["[\"net_revenue\", false]"],
            "row_limit": 25,
            "include_search": True,
        },
    ),
]


def wait_for_marts() -> None:
    client = clickhouse_connect.get_client(
        host="clickhouse",
        port=8123,
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "clickhouse"),
    )
    required = {"daily_sales_kpis", "category_sales", "product_sales"}
    for _ in range(180):
        try:
            existing = {row[0] for row in client.query("SHOW TABLES FROM analytics").result_rows}
            if required.issubset(existing):
                return
        except Exception:
            pass
        time.sleep(10)
    raise TimeoutError("ClickHouse sales marts were not created within 30 minutes")


def chart_layout(charts) -> str:
    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {
            "id": "GRID_ID",
            "type": "GRID",
            "children": ["ROW-1", "ROW-2"],
            "parents": ["ROOT_ID"],
        },
    }
    for row_index in range(2):
        row_id = f"ROW-{row_index + 1}"
        row_charts = charts[row_index * 2 : row_index * 2 + 2]
        layout[row_id] = {
            "id": row_id,
            "type": "ROW",
            "children": [f"CHART-{chart.id}" for chart in row_charts],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
            "parents": ["ROOT_ID", "GRID_ID"],
        }
        for chart in row_charts:
            chart_id = f"CHART-{chart.id}"
            layout[chart_id] = {
                "id": chart_id,
                "type": "CHART",
                "children": [],
                "meta": {"chartId": chart.id, "height": 50, "width": 6},
                "parents": ["ROOT_ID", "GRID_ID", row_id],
            }
    return json.dumps(layout)


def provision() -> None:
    from superset import create_app

    app = create_app()
    with app.app_context():
        from superset import db
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        user = app.appbuilder.sm.find_user(username=os.getenv("SUPERSET_ADMIN_USER", "admin"))
        username = quote_plus(os.getenv("CLICKHOUSE_USER", "default"))
        password = quote_plus(os.getenv("CLICKHOUSE_PASSWORD", "clickhouse"))
        uri = f"clickhousedb://{username}:{password}@clickhouse:8123/analytics"

        database = db.session.query(Database).filter_by(database_name="E-commerce Sales").one_or_none()
        if database is None:
            database = Database(database_name="E-commerce Sales", sqlalchemy_uri=uri)
            db.session.add(database)
        else:
            database.sqlalchemy_uri = uri
        database.expose_in_sqllab = True
        database.created_by = user
        db.session.commit()

        datasets = {}
        for table_name in ("daily_sales_kpis", "category_sales", "product_sales"):
            dataset = (
                db.session.query(SqlaTable)
                .filter_by(database_id=database.id, schema="analytics", table_name=table_name)
                .one_or_none()
            )
            if dataset is None:
                dataset = SqlaTable(
                    database=database,
                    schema="analytics",
                    table_name=table_name,
                    description=f"Sales analytics mart: {table_name}",
                    created_by=user,
                )
                db.session.add(dataset)
                db.session.commit()
            dataset.fetch_metadata()
            dataset.main_dttm_col = "order_date"
            datasets[table_name] = dataset
        db.session.commit()

        charts = []
        for dataset_name, name, viz_type, params in CHARTS:
            dataset = datasets[dataset_name]
            chart = db.session.query(Slice).filter_by(slice_name=name).one_or_none()
            if chart is None:
                chart = Slice(
                    slice_name=name,
                    datasource_id=dataset.id,
                    datasource_type="table",
                    datasource_name=dataset.table_name,
                    viz_type=viz_type,
                    created_by=user,
                )
                db.session.add(chart)
            chart.datasource_id = dataset.id
            chart.datasource_type = "table"
            chart.datasource_name = dataset.table_name
            chart.viz_type = viz_type
            chart.params = json.dumps(
                {
                    "datasource": f"{dataset.id}__table",
                    "viz_type": viz_type,
                    "adhoc_filters": [],
                    "time_range": "No filter",
                    **params,
                }
            )
            charts.append(chart)
        db.session.commit()

        dashboard = db.session.query(Dashboard).filter_by(slug="ecommerce-sales").one_or_none()
        if dashboard is None:
            dashboard = Dashboard(slug="ecommerce-sales", created_by=user)
            db.session.add(dashboard)
        dashboard.dashboard_title = "E-commerce Sales Analytics"
        dashboard.description = "Revenue, discounts, categories and products from the sales pipeline"
        dashboard.published = True
        dashboard.slices = charts
        db.session.flush()
        dashboard.position_json = chart_layout(charts)
        dashboard.json_metadata = json.dumps({"timed_refresh_immune_slices": [], "refresh_frequency": 0})
        db.session.commit()


if __name__ == "__main__":
    wait_for_marts()
    provision()
