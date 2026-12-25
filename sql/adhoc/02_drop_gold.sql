-- Rebuild gold from scratch. Needed because:
--  (1) total_revenue changed type (double -> DECIMAL), and
--  (2) overwritePartitions() only replaces days present in the new result, so the old
--      2024-12-31 and 2025-02-01 partitions would otherwise stay behind, stale.
-- PURGE also deletes the table's files in S3 (without it you keep paying for them).
DROP TABLE IF EXISTS lakehouse.gold.daily_taxi_kpis PURGE;
