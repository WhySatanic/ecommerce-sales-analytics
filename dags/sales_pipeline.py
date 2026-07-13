from datetime import datetime, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.providers.standard.operators.bash import BashOperator

from pipeline.extract import fetch_sales
from pipeline.load import load_to_greenplum
from pipeline.publish import publish_to_clickhouse


@dag(
    dag_id="ecommerce_sales_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["ecommerce", "sales", "etl"],
)
def sales_pipeline():
    @task
    def extract() -> str:
        context = get_current_context()
        run_date = context.get("logical_date") or context["dag_run"].run_after
        return fetch_sales(run_date.date())

    @task
    def load(object_key: str) -> int:
        return load_to_greenplum(object_key)

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt && dbt source freshness && dbt run && dbt test",
    )

    @task
    def publish() -> int:
        return publish_to_clickhouse()

    loaded = load(extract())
    loaded >> dbt_run >> publish()


sales_pipeline()
