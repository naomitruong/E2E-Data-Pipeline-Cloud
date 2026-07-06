"""
Streaming Watchdog DAG — chạy mỗi 5 phút.
Kiểm tra Spark Structured Streaming job (CDC → Iceberg Bronze) còn sống không.
Nếu chết → re-submit qua docker exec (Airflow có /var/run/docker.sock mounted).
"""

import logging
import urllib.request
import json
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator

logger = logging.getLogger(__name__)

SPARK_CONTAINER = "spark-master"
SPARK_MASTER_URL = "spark://spark-master:7077"
SPARK_REST_URL = "http://spark-master:8080/api/json"

SPARK_JOBS = [
    {
        "name": "orders",
        "app_name": "CDC_Kafka_to_Iceberg_Bronze",
        "script": "/opt/spark_jobs/spark_streaming_job.py",
    },
    {
        "name": "customers",
        "app_name": "CDC_Kafka_to_Iceberg_Bronze_Customers",
        "script": "/opt/spark_jobs/spark_streaming_customers_job.py",
    },
]


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 0,
    "start_date": datetime(2026, 6, 29),
}


def check_job_alive(app_name, task_id_alive, task_id_restart,**kwargs):
    """Check Spark REST API for a running CDC streaming application."""
    try:
        with urllib.request.urlopen(SPARK_REST_URL, timeout=10) as resp:
            data = json.loads(resp.read())
        running = [
            a for a in data.get("activeapps", [])
            if a.get("name") == app_name and a.get("state") == "RUNNING"  
        ]
        if running:
            logger.info("Streaming job is alive (app id: %s)", running[0]["id"])
            return task_id_alive
    except Exception as exc:
        logger.warning("Could not reach Spark REST API: %s", exc)

    logger.warning("Streaming job is NOT alive — scheduling restart")
    return task_id_restart


with DAG(
    dag_id="streaming_watchdog_dag",
    default_args=default_args,
    schedule="*/5 * * * *",
    catchup=False,
    tags=["spark", "streaming", "watchdog", "lakehouse"],
) as dag:
    for job in SPARK_JOBS:
        submit_cmd = (
            f"docker exec -d {SPARK_CONTAINER} "
            "/opt/spark/bin/spark-submit "
            f"--master {SPARK_MASTER_URL} "
            "--total-executor-cores 1 "
            "--executor-memory 512m "          
            "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262 "
            f"{job['script']}"
        )

        check = BranchPythonOperator(
            task_id=f"check_{job['name']}",
            python_callable=check_job_alive,
            op_kwargs={
                "app_name": job["app_name"],
                "task_id_alive": f"alive_{job['name']}",
                "task_id_restart": f"restart_{job['name']}",
            },
        )
        alive = EmptyOperator(task_id=f"alive_{job['name']}")
        restart = BashOperator(
            task_id=f"restart_{job['name']}",
            bash_command=submit_cmd,
            execution_timeout=timedelta(minutes=2),
        )

        check >> [alive, restart]
