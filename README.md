# medallion-nyclab

A hands-on 2-day Data Engineering lab on **macOS** building a **Medallion Architecture** with **Apache Iceberg** (Parquet on **AWS S3**), **PySpark SQL** (local Spark UI at `http://localhost:4040`), **Apache Airflow**, a **config-driven FineWeb/LLM** prep pipeline, and **Pi coding agent** Socratic coaching.

## Architecture
- **Bronze:** `lakehouse.bronze.nyc_taxi_trips` (Iceberg/Parquet on S3, raw 1-month NYC Yellow Taxi sample)
- **Silver:** `lakehouse.silver.nyc_taxi_trips` (deduplicated, `MERGE INTO`, partitioned by `days(pickup_date)`) + `lakehouse.silver.nyc_taxi_quarantine`
- **Gold:** `lakehouse.gold.daily_taxi_kpis` (incremental snapshot reads + PySpark SQL aggregations)
- **LLM Prep:** Config-driven Hugging Face FineWeb sample (`configs/fineweb_llm.yaml`)
- **Orchestration:** Local Apache Airflow (`dags/nyc_medallion_dag.py`)

## Quick Start
1. Copy `.env.example` to `.env` and fill in your AWS S3 bucket and credentials (S3 only — no paid compute!).
2. Run `bash scripts/01_bootstrap_mac.sh`
3. Follow `docs/01-day1-medallion-s3.md` and `docs/02-day2-airflow-fineweb.md`.
