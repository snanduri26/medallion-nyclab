-- Quarantine counts per rule
SELECT _quarantine_reason, count(*) AS n
FROM lakehouse.silver.nyc_taxi_quarantine
GROUP BY 1 ORDER BY n DESC;

-- Silver commit history: one row per commit
SELECT snapshot_id, committed_at, operation,
       summary['added-records']   AS added,
       summary['deleted-records'] AS deleted,
       summary['total-records']   AS total
FROM lakehouse.silver.nyc_taxi_trips.snapshots
ORDER BY committed_at;
