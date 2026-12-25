"""Run every statement in a .sql file and print the results.

Usage:  python jobs/run_sql.py sql/adhoc/check_silver.sql
Statements are separated by ';'. Lines starting with '--' are comments and are ignored.
"""
import sys
from spark_session import get_spark


def read_statements(path):
    text = "\n".join(line for line in open(path) if not line.strip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip()]


def main():
    spark = get_spark("run-sql")
    for stmt in read_statements(sys.argv[1]):
        print("\n>>", stmt)
        spark.sql(stmt).show(100, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
