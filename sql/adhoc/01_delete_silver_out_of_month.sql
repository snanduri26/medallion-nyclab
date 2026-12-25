-- One-off cleanup. The new pickup_outside_month rule only affects rows MERGE sees;
-- MERGE never removes rows already in silver, so the 22 strays loaded earlier must be deleted.
DELETE FROM lakehouse.silver.nyc_taxi_trips
WHERE pickup_date < DATE'2025-01-01' OR pickup_date >= DATE'2025-02-01';
