"""Airflow DAG: namespaces -> bronze -> silver -> validate -> [gold, fineweb].

Each task is a BashOperator that runs one of our jobs with the Spark venv's Python.
{{ ds }} is Airflow's logical date (YYYY-MM-DD) for the run; it becomes --run-date,
so every task in one run works on the same partition, and re-running a date is safe.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

REPO = os.path.expanduser("~/de-lab/medallion-nyclab")
# Every task: load the lab environment (AWS profile, BUCKET, Java 17), then use the Spark venv
PREFIX = f"source ~/de-lab/env.sh && cd {REPO} && .venv-spark/bin/python"

default_args = {
    "owner": "de-lab",
    "retries": 1,                          # one automatic retry per task
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="nyc_medallion_pysql_dag",
    description="NYC taxi medallion pipeline on Iceberg + Glue, plus FineWeb LLM prep",
    start_date=datetime(2025, 1, 1),
    schedule=None,                         # manual triggers only, while learning
    catchup=False,                         # don't auto-create runs for past dates
    max_active_runs=1,                     # one pipeline run at a time
    default_args=default_args,
    tags=["medallion", "iceberg", "lab"],
) as dag:

    create_namespaces = BashOperator(
        task_id="create_namespaces",
        bash_command=f"{PREFIX} jobs/run_sql.py sql/01_create_namespaces.sql",
    )

    bronze = BashOperator(
        task_id="bronze_ingest",
        bash_command=f"{PREFIX} jobs/ingest_bronze_iceberg.py --run-date {{{{ ds }}}} --mode overwrite",
    )

    silver = BashOperator(
        task_id="silver_transform",
        bash_command=f"{PREFIX} jobs/transform_silver_pysql.py --run-date {{{{ ds }}}}",
    )

    validate = BashOperator(
        task_id="validate_silver_dq",
        bash_command=f"{PREFIX} jobs/validate_silver.py --run-date {{{{ ds }}}}",
        retries=0,                         # a failed DQ check is a data problem, retrying won't fix it
    )

    gold = BashOperator(
        task_id="build_gold",
        bash_command=f"{PREFIX} jobs/build_gold_pysql.py --run-date {{{{ ds }}}}",
    )

    fineweb = BashOperator(
        task_id="fineweb_prep",
        bash_command=f"{PREFIX} jobs/fineweb_config_pipeline.py --config configs/fineweb_llm.yaml --run-date {{{{ ds }}}}",
    )

    create_namespaces >> bronze >> silver >> validate >> [gold, fineweb]
