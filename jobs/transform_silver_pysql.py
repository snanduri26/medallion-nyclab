import argparse

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="lakehouse")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()

    # TODO 1: Query bronze table for --run-date and derive pickup_date.
    # TODO 2: Split bad rows (null IDs/timestamps, fare <= 0, distance < 0) into quarantine with _quarantine_reason.
    # TODO 3: Deduplicate clean rows with Window + row_number() and MERGE INTO silver Iceberg table.
    raise NotImplementedError("Complete TODOs in jobs/transform_silver_pysql.py")

if __name__ == "__main__":
    main()
