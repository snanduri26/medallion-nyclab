-- Reference SQL for Silver -> Gold daily KPIs
CREATE OR REPLACE TABLE lakehouse.gold.daily_taxi_kpis
USING iceberg AS
SELECT
    pickup_date,
    COUNT(*) AS total_trips,
    ROUND(SUM(trip_distance), 2) AS total_miles,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(fare_amount), 2) AS avg_fare
FROM lakehouse.silver.nyc_taxi_trips
GROUP BY pickup_date
ORDER BY pickup_date;
