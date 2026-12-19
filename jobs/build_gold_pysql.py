import argparse
from pyspark.sql import SparkSession

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="lakehouse")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("nyc-gold-pysql")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .getOrCreate()
    )

    spark.sql(f"""
        CREATE OR REPLACE TABLE {args.catalog}.gold.daily_taxi_kpis
        USING iceberg AS
        SELECT
            pickup_date,
            COUNT(*) AS total_trips,
            ROUND(SUM(trip_distance), 2) AS total_miles,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(fare_amount), 2) AS avg_fare
        FROM {args.catalog}.silver.nyc_taxi_trips
        GROUP BY pickup_date
        ORDER BY pickup_date
    """)
    print("Gold KPIs Iceberg table updated.")
    spark.stop()

if __name__ == "__main__":
    main()
