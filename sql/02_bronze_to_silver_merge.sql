MERGE INTO lakehouse.silver.nyc_taxi_trips AS target
USING staged_silver_trips AS source
ON target.trip_id = source.trip_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
