"""Bronze: load the raw NYC taxi Parquet file as-is into an Iceberg table, plus audit columns.

Usage:
  python jobs/ingest_bronze_iceberg.py --run-date 2025-01-31 --mode overwrite
  add --pause to keep Spark (and the UI at localhost:4040) open at the end
"""
import argparse
from pyspark.sql import functions as F
from spark_session import get_spark

TABLE = "lakehouse.bronze.nyc_taxi_trips"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/raw/yellow_tripdata_2025-01.parquet")
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--mode", default="overwrite", choices=["append", "overwrite"])
    parser.add_argument("--pause", action="store_true")
    args = parser.parse_args()

    spark = get_spark("bronze-ingest")

    raw = spark.read.parquet(args.input)

    bronze = (raw.withColumn("_ingested_at", F.current_timestamp())
                 .withColumn("_source_file", F.col("_metadata.file_path"))
                 .withColumn("_run_date", F.to_date(F.lit(args.run_date))))

    if not spark.catalog.tableExists(TABLE):
        bronze.writeTo(TABLE).partitionedBy(F.col("_run_date")).create()
    elif args.mode == "append":
        bronze.writeTo(TABLE).append()                 # re-running duplicates the data
    else:
        bronze.writeTo(TABLE).overwritePartitions()    # replaces only this run's partition: idempotent

    spark.sql(f"SELECT _run_date, count(*) AS rows FROM {TABLE} GROUP BY _run_date").show()

    if args.pause:
        input("Explore http://localhost:4040, then press Enter...")
    spark.stop()


if __name__ == "__main__":
    main()
