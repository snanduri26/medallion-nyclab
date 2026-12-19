# Day 2: Airflow Orchestration & Config-Driven FineWeb Prep

## Checkpoints
1. Launch Airflow locally (`airflow standalone`).
2. Copy or symlink `dags/nyc_medallion_dag.py` into `$AIRFLOW_HOME/dags/`.
3. Trigger a run for `{{ ds }}` and watch the DQ gate (`validate_silver_dq`).
4. Run `python jobs/fineweb_config_pipeline.py --config configs/fineweb_llm.yaml`.
