"""
dbt Orchestration DAG — replaces warehouse_transform_dag.

Runs dbt models in layer order (Bronze → Silver → Gold) with
quality tests after each Silver/Gold layer. Hourly schedule.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = "--project-dir /dbt"

# Plain dbt for non-dataset-producing steps (debug, docs).
DBT_CMD = "docker exec dbt dbt"

# dbt-ol wrapper for run/test — emits OpenLineage events to Marquez.
# openlineage-dbt catches emit errors as warnings, so if Marquez is down
# the task still succeeds (it just won't record lineage).
OL_ENV = (
    "-e OPENLINEAGE_URL=http://marquez:5000 "
    "-e OPENLINEAGE_NAMESPACE=lakehouse-pipeline"
)
DBT_OL_CMD = f"docker exec {OL_ENV} dbt dbt-ol"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2026, 6, 24),
}

with DAG(
    dag_id="dbt_orchestration_dag",
    default_args=default_args,
    description="Orchestrates dbt models in layer order with quality tests",
    schedule="@hourly",
    catchup=False,
    tags=["dbt", "lakehouse", "iceberg", "medallion"],
) as dag:

    dbt_debug = BashOperator(
        task_id="dbt_debug",
        bash_command=f"{DBT_CMD} debug {PROJECT}",
        execution_timeout=timedelta(minutes=5),
    )

    dbt_run_bronze = BashOperator(
        task_id="dbt_run_bronze",
        bash_command=f"{DBT_OL_CMD} run {PROJECT} --select bronze",
        execution_timeout=timedelta(minutes=10),
    )

    dbt_test_bronze = BashOperator(
        task_id="dbt_test_bronze",
        bash_command=f"{DBT_OL_CMD} test {PROJECT} --select bronze",
        execution_timeout=timedelta(minutes=10),
    )

    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=f"{DBT_OL_CMD} run {PROJECT} --select silver",
        execution_timeout=timedelta(minutes=15),
    )

    dbt_test_silver = BashOperator(
        task_id="dbt_test_silver",
        bash_command=f"{DBT_OL_CMD} test {PROJECT} --select silver",
        execution_timeout=timedelta(minutes=10),
    )

    dbt_run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=f"{DBT_OL_CMD} run {PROJECT} --select gold",
        execution_timeout=timedelta(minutes=15),
    )

    dbt_test_gold = BashOperator(
        task_id="dbt_test_gold",
        bash_command=f"{DBT_OL_CMD} test {PROJECT} --select gold",
        execution_timeout=timedelta(minutes=10),
    )

    dbt_generate_docs = BashOperator(
        task_id="dbt_generate_docs",
        bash_command=f"{DBT_CMD} docs generate {PROJECT}",
        execution_timeout=timedelta(minutes=5),
    )

    (
        dbt_run_bronze >> dbt_test_bronze
        >> dbt_run_silver >> dbt_test_silver
        >> dbt_run_gold   >> dbt_test_gold
        >> dbt_generate_docs
    )
