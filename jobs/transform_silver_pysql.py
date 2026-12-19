import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="lakehouse")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("nyc-silver-pysql")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .getOrCreate()
    )

    bronze_df = spark.sql(f"""
        SELECT *, CAST(tpep_pickup_datetime AS DATE) AS pickup_date
        FROM {args.catalog}.bronze.nyc_taxi_trips
        WHERE CAST(tpep_pickup_datetime AS DATE) = DATE '{args.run_date}'
    """)

    quarantine_cond = (
        F.col("VendorID").isNull()
        | F.col("tpep_pickup_datetime").isNull()
        | (F.col("fare_amount") <= 0)
        | (F.col("trip_distance") < 0)
    )

    quarantine_df = (
        bronze_df.filter(quarantine_cond)
        .withColumn(
            "_quarantine_reason",
            F.when(F.col("VendorID").isNull(), "null_vendor_id")
             .when(F.col("tpep_pickup_datetime").isNull(), "null_pickup_ts")
             .when(F.col("fare_amount") <= 0, "non_positive_fare")
             .otherwise("negative_distance"),
        )
    )
    quarantine_df.writeTo(f"{args.catalog}.silver.nyc_taxi_quarantine").append()

    dedup_window = Window.partitionBy(
        "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID"
    ).orderBy(F.col("_ingested_at").desc())

    silver_df = (
        bronze_df.filter(~quarantine_cond)
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    silver_df.createOrReplaceTempView("staged_silver_trips")

    spark.sql(f"""
        MERGE INTO {args.catalog}.silver.nyc_taxi_trips AS t
        USING staged_silver_trips AS s
        ON t.VendorID = s.VendorID
           AND t.tpep_pickup_datetime = s.tpep_pickup_datetime
           AND t.PULocationID = s.PULocationID
           AND t.DOLocationID = s.DOLocationID
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    spark.stop()

if __name__ == "__main__":
    main()
