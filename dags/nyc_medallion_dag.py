from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="nyc_medallion_pysql_dag",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["medallion", "iceberg", "pysql"],
) as dag:
    bronze = BashOperator(
        task_id="ingest_bronze_iceberg",
        bash_command="python jobs/ingest_bronze_iceberg.py --run-date {{ ds }}",
    )
    silver = BashOperator(
        task_id="transform_silver_pysql",
        bash_command="python jobs/transform_silver_pysql.py --run-date {{ ds }}",
    )
    validate = BashOperator(
        task_id="validate_silver_dq",
        bash_command="python jobs/validate_silver.py --run-date {{ ds }}",
    )
    gold = BashOperator(
        task_id="build_gold_pysql",
        bash_command="python jobs/build_gold_pysql.py --run-date {{ ds }}",
    )
    fineweb = BashOperator(
        task_id="fineweb_config_llm_prep",
        bash_command="python jobs/fineweb_config_pipeline.py --config configs/fineweb_llm.yaml",
    )

    bronze >> silver >> validate >> [gold, fineweb]
