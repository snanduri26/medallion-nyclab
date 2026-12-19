import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/raw/yellow_tripdata_2025-01.parquet")
    parser.add_argument("--catalog", default="lakehouse")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("nyc-bronze-iceberg")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .getOrCreate()
    )

    df = (
        spark.read.parquet(args.input)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_run_date", F.lit(args.run_date))
    )
    df.writeTo(f"{args.catalog}.bronze.nyc_taxi_trips").createOrReplace()
    print("Bronze Iceberg table written successfully.")
    spark.stop()

if __name__ == "__main__":
    main()
