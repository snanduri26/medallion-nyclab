-- Reference SQL for Bronze -> Silver deduplicated MERGE INTO
MERGE INTO lakehouse.silver.nyc_taxi_trips AS t
USING staged_silver_trips AS s
ON t.VendorID = s.VendorID
   AND t.tpep_pickup_datetime = s.tpep_pickup_datetime
   AND t.PULocationID = s.PULocationID
   AND t.DOLocationID = s.DOLocationID
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
