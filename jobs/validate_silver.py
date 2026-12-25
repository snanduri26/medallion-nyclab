"""Data-quality gate for silver. Exit code 0 = clean, 1 = failed.

Airflow reads the exit code: if this task fails, gold never runs on bad data.
All checks are computed in ONE scan of silver (one SELECT with many SUM(CASE ...)),
instead of one query per check.

Usage:  python jobs/validate_silver.py --run-date 2025-01-31
"""
import argparse
import sys
import yaml
from spark_session import get_spark
from transform_silver_pysql import month_bounds

SILVER = "lakehouse.silver.nyc_taxi_trips"

# name -> condition that marks a BAD row. Every count must be 0.
CHECKS = {
    "null_keys": "trip_id IS NULL OR VendorID IS NULL OR tpep_pickup_datetime IS NULL OR tpep_dropoff_datetime IS NULL",
    "non_positive_fare": "fare_amount <= 0",
    "negative_distance": "trip_distance < 0",
    "dropoff_before_pickup": "tpep_dropoff_datetime < tpep_pickup_datetime",
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--config", default="configs/pipeline.yaml")
    args = parser.parse_args()

    cfg = yaml.safe_load(open(args.config))
    start, nxt = month_bounds(cfg["nyc_taxi"]["year_month"])
    # Rows loaded by THIS run must fall inside THIS run's month (needs start, nxt and run_date, so it lives here)
    checks = {**CHECKS,
              "run_rows_outside_month": f"_run_date = DATE'{args.run_date}' AND "
                                        f"(pickup_date < DATE'{start}' OR pickup_date >= DATE'{nxt}')"}
    spark = get_spark("validate-silver")

    bad_counts = ",\n       ".join(f"SUM(CASE WHEN {cond} THEN 1 ELSE 0 END) AS {name}" for name, cond in checks.items())
    row = spark.sql(f"""
        SELECT count(*)                                  AS total_rows,
               SUM(CASE WHEN pickup_date >= DATE'{start}' AND pickup_date < DATE'{nxt}' THEN 1 ELSE 0 END) AS rows_for_month,
               count(*) - count(DISTINCT trip_id)        AS duplicate_trip_ids,
               {bad_counts}
        FROM {SILVER}""").first().asDict()
    spark.stop()

    failures = []
    if row["rows_for_month"] == 0:
        failures.append(f"rows_for_month = 0 (no silver rows for {cfg['nyc_taxi']['year_month']})")
    for name in ["duplicate_trip_ids", *checks]:
        if row[name]:
            failures.append(f"{name} = {row[name]}")

    print(f"\nSilver DQ report (run {args.run_date})")
    for k, v in row.items():
        print(f"  {k:<24} {v}")

    if failures:
        print("\nFAILED:\n  " + "\n  ".join(failures))
        sys.exit(1)
    print("\nPASSED")
    sys.exit(0)


if __name__ == "__main__":
    main()
