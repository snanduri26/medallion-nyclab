import argparse

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="lakehouse")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()

    # TODO: Build daily KPIs from silver using PySpark SQL and write to gold Iceberg table.
    raise NotImplementedError("Complete TODOs in jobs/build_gold_pysql.py")

if __name__ == "__main__":
    main()
