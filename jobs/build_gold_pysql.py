"""Gold: daily KPIs recomputed from silver, replacing the days it computes.

Usage:
  python jobs/build_gold_pysql.py --run-date 2025-01-31
"""
import argparse
from pyspark.sql import functions as F
from spark_session import get_spark

GOLD = "lakehouse.gold.daily_taxi_kpis"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--pause", action="store_true")
    args = parser.parse_args()
    spark = get_spark("gold-kpis")

    kpis = (spark.sql(open("sql/03_silver_to_gold_kpis.sql").read())
                 .withColumn("_built_at", F.current_timestamp())
                 .withColumn("_run_date", F.to_date(F.lit(args.run_date))))

    if not spark.catalog.tableExists(GOLD):
        kpis.writeTo(GOLD).partitionedBy(F.col("pickup_date")).create()
    else:
        kpis.writeTo(GOLD).overwritePartitions()     # replaces only the days present in kpis

    spark.table(GOLD).orderBy("pickup_date").show(50, truncate=False)
    print("days in gold:", spark.table(GOLD).count())

    if args.pause:
        input("Explore http://localhost:4040, then press Enter...")
    spark.stop()


if __name__ == "__main__":
    main()
