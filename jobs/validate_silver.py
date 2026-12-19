import argparse
import sys
from pyspark.sql import SparkSession

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="lakehouse")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("validate-silver").getOrCreate()
    nulls = spark.sql(f"""
        SELECT COUNT(*) AS cnt
        FROM {args.catalog}.silver.nyc_taxi_trips
        WHERE VendorID IS NULL OR tpep_pickup_datetime IS NULL OR fare_amount <= 0
    """).collect()[0]["cnt"]

    if nulls > 0:
        print(f"DQ FAILED: Found {nulls} invalid rows in Silver.")
        spark.stop()
        sys.exit(1)

    print("DQ PASSED: Silver table satisfies all checks.")
    spark.stop()

if __name__ == "__main__":
    main()
