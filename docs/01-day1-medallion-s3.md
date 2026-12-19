# Day 1: Environment, AWS S3 & Iceberg Medallion Tables

## Checkpoints
1. Run `bash scripts/01_bootstrap_mac.sh` and copy `.env.example` to `.env`.
2. Download the 1-month NYC Taxi Parquet sample: `python scripts/download_nyc_sample.py`.
3. Run `jobs/ingest_bronze_iceberg.py` and inspect `http://localhost:4040`.
4. Run `jobs/transform_silver_pysql.py` and verify deduplication + quarantine counts.
5. Run `jobs/build_gold_pysql.py` and inspect Iceberg time travel snapshots.
