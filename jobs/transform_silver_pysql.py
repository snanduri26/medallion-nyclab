"""Silver: data quality rules -> quarantine, dedup within the run, MERGE INTO silver.

Usage:
  python jobs/transform_silver_pysql.py --run-date 2025-01-31
  add --pause to keep Spark (and the UI at localhost:4040) open at the end
"""
import argparse
import datetime as dt
import yaml
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from spark_session import get_spark

BRONZE = "lakehouse.bronze.nyc_taxi_trips"
SILVER = "lakehouse.silver.nyc_taxi_trips"
QUARANTINE = "lakehouse.silver.nyc_taxi_quarantine"
# Natural key: the columns that together identify one trip (TLC data has no trip ID)
KEY_COLS = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID"]


def month_bounds(year_month):
    """'2025-01' -> (2025-01-01, 2025-02-01): first day of the month, first day of the next month."""
    y, m = map(int, year_month.split("-"))
    return dt.date(y, m, 1), dt.date(y + (m == 12), m % 12 + 1, 1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--config", default="configs/pipeline.yaml")
    parser.add_argument("--pause", action="store_true")
    args = parser.parse_args()

    cfg = yaml.safe_load(open(args.config))
    month_start, next_month = month_bounds(cfg["nyc_taxi"]["year_month"])
    spark = get_spark("silver-transform")

    # 1. Read only this run's bronze partition (partition pruning) and derive pickup_date
    bronze = (spark.table(BRONZE)
              .where(F.col("_run_date") == args.run_date)
              .withColumn("pickup_date", F.to_date("tpep_pickup_datetime")))

    # 2. Tag each row with the FIRST rule it breaks; clean rows get null
    reason = (F.when(F.col("VendorID").isNull() | F.col("tpep_pickup_datetime").isNull()
                     | F.col("tpep_dropoff_datetime").isNull(), "null_id_or_timestamp")
               .when(F.col("fare_amount") <= 0, "non_positive_fare")
               .when(F.col("trip_distance") < 0, "negative_distance")
               .when(F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"), "dropoff_before_pickup")
               .when((F.col("pickup_date") < F.lit(month_start)) | (F.col("pickup_date") >= F.lit(next_month)),
                     "pickup_outside_month"))

    tagged = bronze.withColumn("_quarantine_reason", reason)
    clean = tagged.where(F.col("_quarantine_reason").isNull()).drop("_quarantine_reason")
    bad = tagged.where(F.col("_quarantine_reason").isNotNull())

    # Quarantine is loaded per run, so it is idempotent the same way bronze is
    if not spark.catalog.tableExists(QUARANTINE):
        bad.writeTo(QUARANTINE).partitionedBy(F.col("_run_date")).create()
    else:
        bad.writeTo(QUARANTINE).overwritePartitions()

    # 3. Dedup within this run: keep the newest copy of each key (this causes a shuffle on KEY_COLS)
    w = Window.partitionBy(*KEY_COLS).orderBy(F.col("_ingested_at").desc())
    deduped = (clean.withColumn("_rn", F.row_number().over(w))
                    .where(F.col("_rn") == 1)
                    .drop("_rn")
                    .withColumn("trip_id", F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in KEY_COLS]), 256)))

    # Create an empty silver table once, with the right schema and partitioning
    if not spark.catalog.tableExists(SILVER):
        deduped.limit(0).writeTo(SILVER).partitionedBy(F.days("pickup_date")).create()

    # 4. Upsert into silver (dedup across runs)
    deduped.createOrReplaceTempView("staged_silver_trips")
    spark.sql(open("sql/02_bronze_to_silver_merge.sql").read())

    # Reconciliation: bronze must equal quarantined + clean
    n_bronze, n_bad, n_clean, n_dedup = bronze.count(), bad.count(), clean.count(), deduped.count()
    print(f"bronze={n_bronze} quarantined={n_bad} clean={n_clean} after_dedup={n_dedup} "
          f"dupes_removed={n_clean - n_dedup} check={n_bronze == n_bad + n_clean}")
    print("silver total:", spark.table(SILVER).count())

    if args.pause:
        input("Explore http://localhost:4040, then press Enter...")
    spark.stop()


if __name__ == "__main__":
    main()
