"""Time travel on silver: count the out-of-month rows before and after the cleanup DELETE.

Finds the snapshot just before the first commit that reduced the row count,
then queries the table AS OF that snapshot. No snapshot IDs to copy by hand.

Usage:  python jobs/time_travel_check.py
"""
import yaml
from spark_session import get_spark
from transform_silver_pysql import month_bounds

SILVER = "lakehouse.silver.nyc_taxi_trips"


def main():
    cfg = yaml.safe_load(open("configs/pipeline.yaml"))
    start, nxt = month_bounds(cfg["nyc_taxi"]["year_month"])
    where = f"pickup_date < DATE'{start}' OR pickup_date >= DATE'{nxt}'"

    spark = get_spark("time-travel")
    snaps = spark.sql(f"""
        SELECT snapshot_id, committed_at, operation,
               CAST(summary['total-records'] AS BIGINT) AS total
        FROM {SILVER}.snapshots ORDER BY committed_at""").collect()

    print("\nSilver snapshot history:")
    for s in snaps:
        print(f"  {s.snapshot_id}  {s.committed_at}  {s.operation:<9}  total={s.total}")

    before = next((snaps[i - 1] for i in range(1, len(snaps)) if snaps[i].total < snaps[i - 1].total), None)
    if before is None:
        print("\nNo commit reduced the row count yet. Run sql/adhoc/01_delete_silver_out_of_month.sql first.")
    else:
        then = spark.sql(f"SELECT count(*) AS n FROM {SILVER} VERSION AS OF {before.snapshot_id} WHERE {where}").first().n
        now = spark.sql(f"SELECT count(*) AS n FROM {SILVER} WHERE {where}").first().n
        print(f"\nOut-of-month rows AS OF snapshot {before.snapshot_id}: {then}")
        print(f"Out-of-month rows now: {now}")
    spark.stop()


if __name__ == "__main__":
    main()
