-- Bronze commit history
SELECT snapshot_id, committed_at, operation,
       summary['added-records'] AS added,
       summary['total-records'] AS total
FROM lakehouse.bronze.nyc_taxi_trips.snapshots
ORDER BY committed_at;

-- Data files in the current snapshot
SELECT file_path, record_count, file_size_in_bytes
FROM lakehouse.bronze.nyc_taxi_trips.files;

-- Where the table lives in S3
DESCRIBE TABLE EXTENDED lakehouse.bronze.nyc_taxi_trips;
