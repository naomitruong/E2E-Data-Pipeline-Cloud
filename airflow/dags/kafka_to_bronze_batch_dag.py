"""
Kafka → Iceberg Bronze batch DAG.

Runs the Spark batch jobs on a schedule (not continuous streaming): each run
reads all available Kafka CDC messages once, appends them to the Iceberg bronze
tables, then exits and frees its resources. The schedule interval below is the
end-to-end latency (data is at most one interval old).

Unlike streaming_watchdog_dag (which keeps a long-running job alive), these
tasks are expected to finish, so spark-submit runs in the FOREGROUND — Airflow
tracks the exit code and marks the task success/failure accordingly.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_CONTAINER = "spark-master"
SPARK_MASTER_URL = "spark://spark-master:7077"

SPARK_PACKAGES = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)

SPARK_JOBS = [
    {"name": "orders", "script": "/opt/spark_jobs/spark_streaming_job.py"},
    {"name": "customers", "script": "/opt/spark_jobs/spark_streaming_customers_job.py"}
]

def submit_cmd(script: str) -> str:
    """Return the spark-submit command to run a Spark job in the Spark container."""
    return (
        f"docker exec {SPARK_CONTAINER} "
        f"/opt/spark/bin/spark-submit "
        f"--master {SPARK_MASTER_URL} "
        f"--total-executor-cores 1 "
        f"--executor-memory 512m "
        f"--packages {SPARK_PACKAGES} "
        f"{script}"
    )

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "start_date": datetime(2026, 6, 30),
}

with DAG(
    dag_id="kafka_to_bronze_batch_dag",
    default_args=default_args,
    description="Batch load kafka CDC -> Iceberg Bronze tables",
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["spark", "kafka", "iceberg", "bronze", "batch"]
)as dag:
    prev = None
    for job in SPARK_JOBS:
        task=BashOperator(
            task_id=f"load_{job['name']}",
            bash_command=submit_cmd(job["script"]),
            execution_timeout=timedelta(minutes=10)
        )
        if prev: 
            prev >> task
        prev=task