import argparse

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/raw/yellow_tripdata_2025-01.parquet")
    parser.add_argument("--catalog", default="lakehouse")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()

    # TODO 1: Create a SparkSession with Iceberg extensions enabled.
    # TODO 2: Read the Parquet file and add _ingested_at, _source_file, and _run_date columns.
    # TODO 3: Write to {args.catalog}.bronze.nyc_taxi_trips as an Iceberg table.
    raise NotImplementedError("Complete TODOs in jobs/ingest_bronze_iceberg.py")

if __name__ == "__main__":
    main()
